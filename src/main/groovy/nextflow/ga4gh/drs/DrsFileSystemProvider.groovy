/*
 * Copyright 2013-2024, Seqera Labs
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package nextflow.ga4gh.drs

import groovy.transform.CompileStatic
import groovy.util.logging.Slf4j
import nextflow.Global
import nextflow.Session
import nextflow.file.FileHelper

import java.nio.ByteBuffer
import java.nio.channels.Channels
import java.nio.channels.ReadableByteChannel
import java.nio.channels.SeekableByteChannel
import java.nio.file.AccessDeniedException
import java.nio.file.AccessMode
import java.nio.file.CopyOption
import java.nio.file.DirectoryStream
import java.nio.file.FileStore
import java.nio.file.FileSystem
import java.nio.file.FileSystemNotFoundException
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.OpenOption
import java.nio.file.Path
import java.nio.file.ProviderMismatchException
import java.nio.file.StandardOpenOption
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.attribute.FileAttribute
import java.nio.file.attribute.FileAttributeView
import java.nio.file.spi.FileSystemProvider

/**
 * Read-only JSR-203 {@link FileSystemProvider} for the {@code drs://} scheme.
 *
 * <h3>Reading objects</h3>
 * When Nextflow reads a DRS object, {@link #newByteChannel} and
 * {@link #newInputStream} resolve the {@code drs://} URI via {@link DrsClient}
 * and stream the bytes from the access URL it returns (see
 * {@link #openAccessUrl}). That includes staging a {@code drs://} task input
 * into a work directory on another file system: Nextflow copies foreign
 * files into the work directory before the task runs, so with a local work
 * directory the TES server receives a local copy rather than the
 * {@code drs://} URI.
 *
 * <h3>Authentication</h3>
 * Credentials for each DRS host may be configured via {@code drs.hosts} in
 * {@code nextflow.config}, and are sent only to that host. Without it, the
 * global credentials ({@code drs.accessToken}, or {@code drs.username} and
 * {@code drs.password}) are sent with every DRS metadata request.
 * The resolved {@link DrsClient.AccessUrl} may itself carry additional headers
 * (e.g. a presigned-URL auth header) that are forwarded to the final download.
 *
 * @author nf-ga4gh contributors
 */
@Slf4j
@CompileStatic
class DrsFileSystemProvider extends FileSystemProvider {

    static final String SCHEME = 'drs'

    private static final List<String> HOST_OPTIONS = ['accessToken', 'username', 'password', 'passport']

    private final Map<URI, FileSystem> fileSystemMap = new LinkedHashMap<>(20)

    /** The hosts that were sent the global credentials, to warn when there is more than one */
    private final Set<String> globalCredentialsHosts = new LinkedHashSet<>()

    @Override
    String getScheme() { SCHEME }

    // -------------------------------------------------------------------------
    // FileSystem lifecycle
    // -------------------------------------------------------------------------

    @Override
    FileSystem newFileSystem(URI uri, Map<String, ?> env) throws IOException {
        if (uri.scheme?.toLowerCase() != SCHEME)
            throw new IllegalArgumentException("Not a valid DRS URI scheme: ${uri.scheme}")
        final key = baseKey(uri)
        if (fileSystemMap.containsKey(key))
            throw new IllegalStateException("DRS file system already exists for: $key")
        return new DrsFileSystem(this, key)
    }

    @Override
    FileSystem getFileSystem(URI uri) {
        getOrCreateFileSystem(uri, false)
    }

    private FileSystem getOrCreateFileSystem(URI uri, boolean canCreate) {
        final key = baseKey(uri)
        if (!canCreate) {
            final fs = fileSystemMap[key]
            if (!fs) throw new FileSystemNotFoundException("DRS file system not found: $key")
            return fs
        }
        synchronized (fileSystemMap) {
            FileSystem fs = fileSystemMap[key]
            if (!fs) {
                fs = new DrsFileSystem(this, key)
                fileSystemMap[key] = fs
            }
            return fs
        }
    }

    @Override
    Path getPath(URI uri) {
        final fs = (DrsFileSystem) getOrCreateFileSystem(uri, true)
        // The path component of drs://host/object_id is /object_id
        return new DrsPath(fs, uri.path ?: '/')
    }

    /** Normalised base key: {@code drs://host} (lower-cased, no trailing slash) */
    private static URI baseKey(URI uri) {
        new URI(SCHEME, uri.authority?.toLowerCase(), null, null, null)
    }

    // -------------------------------------------------------------------------
    // Core I/O — resolution happens here, lazily, for local execution only
    // -------------------------------------------------------------------------

    @Override
    SeekableByteChannel newByteChannel(Path path, Set<? extends OpenOption> options, FileAttribute<?>... attrs) throws IOException {
        checkDrsPath(path)
        for (OpenOption opt : options) {
            if (opt == StandardOpenOption.APPEND || opt == StandardOpenOption.WRITE)
                throw new UnsupportedOperationException("'$opt' not allowed on DRS paths")
        }

        final drsUri = path.toUri()
        log.debug "[DRS] Opening byte channel for: $drsUri"

        final accessUrl = newDrsClient(drsUri).resolve(drsUri)
        log.debug "[DRS] Resolved to: ${accessUrl.url}"

        final stream = openAccessUrl(accessUrl)
        final ReadableByteChannel channel = Channels.newChannel(stream)

        return new SeekableByteChannel() {
            private long _position = 0

            @Override
            int read(ByteBuffer buffer) throws IOException {
                final len = channel.read(buffer)
                if (len > 0)
                    _position += len
                return len
            }

            @Override int write(ByteBuffer src) { throw new UnsupportedOperationException('Write not supported') }
            @Override long position() { _position }
            @Override SeekableByteChannel position(long newPos) { throw new UnsupportedOperationException('Seek not supported') }
            // Return a modest default; callers like Files.readAllBytes use this as a buffer-size hint
            @Override long size() { 8192L }
            @Override SeekableByteChannel truncate(long size) { throw new UnsupportedOperationException('Truncate not supported') }
            @Override boolean isOpen() { true }
            @Override void close() { channel.close() }
        }
    }

    @Override
    InputStream newInputStream(Path path, OpenOption... options) throws IOException {
        checkDrsPath(path)
        final drsUri = path.toUri()
        log.debug "[DRS] Opening input stream for: $drsUri"

        final accessUrl = newDrsClient(drsUri).resolve(drsUri)
        return openAccessUrl(accessUrl)
    }

    /**
     * Open the bytes behind a resolved access URL: over HTTP(S) with the
     * headers the DRS server gave, through the JDK for {@code ftp://} and
     * {@code file://}, and through Nextflow's file systems for anything else,
     * such as {@code s3://}, {@code gs://} or {@code az://}, which needs the
     * matching plugin (nf-amazon, nf-google, nf-azure).
     */
    protected InputStream openAccessUrl(DrsClient.AccessUrl access) throws IOException {
        final URI uri
        try {
            uri = new URI(access.url)
        }
        catch (URISyntaxException e) {
            throw new IOException("DRS server returned an invalid access URL: ${redact(access.url)}", e)
        }
        final scheme = uri.scheme?.toLowerCase()
        if (scheme == 'http' || scheme == 'https') {
            final conn = uri.toURL().openConnection() as HttpURLConnection
            access.headers.each { k, v -> conn.setRequestProperty(k, v) }
            final status = conn.responseCode
            if (status < 200 || status >= 300) {
                final body = conn.errorStream?.text?.take(500) ?: '(no body)'
                conn.disconnect()
                throw new IOException("DRS download from '${redact(access.url)}' failed with HTTP ${status}: ${body}")
            }
            return conn.inputStream
        }
        if (scheme == 'ftp' || scheme == 'file')
            return uri.toURL().openStream()
        final Path target
        try {
            target = FileHelper.asPath(access.url)
        }
        catch (Exception e) {
            throw new IOException("Can't read DRS access URL '${redact(access.url)}': Nextflow has no file system for `${scheme}://` -- " +
                "add the plugin for it to your config, e.g. nf-amazon for s3://, nf-google for gs://, nf-azure for az://", e)
        }
        return Files.newInputStream(target)
    }

    /** An access URL for messages: presigned URLs carry credentials in their query. */
    protected static String redact(String url) {
        final q = url == null ? -1 : url.indexOf('?')
        return q >= 0 ? url.substring(0, q) + '?...' : url
    }

    // -------------------------------------------------------------------------
    // Attribute / access checks
    // -------------------------------------------------------------------------

    @Override
    void checkAccess(Path path, AccessMode... modes) throws IOException {
        checkDrsPath(path)
        for (AccessMode m : modes) {
            if (m == AccessMode.WRITE)
                throw new AccessDeniedException('Write mode not supported by DRS file system')
            if (m == AccessMode.EXECUTE)
                throw new AccessDeniedException('Execute mode not supported by DRS file system')
        }
    }

    @Override
    def <A extends BasicFileAttributes> A readAttributes(Path path, Class<A> type, LinkOption... options) throws IOException {
        checkDrsPath(path)
        if (type != BasicFileAttributes && type != DrsFileAttributes)
            throw new UnsupportedOperationException("Unsupported attributes type '${type}' for DRS file system")
        final drsUri = path.toUri()
        final stat = newDrsClient(drsUri).stat(drsUri)
        return (A) new DrsFileAttributes(stat)
    }

    @Override
    Map<String, Object> readAttributes(Path path, String attributes, LinkOption... options) throws IOException {
        checkDrsPath(path)
        final attrs = readAttributes(path, BasicFileAttributes, options)
        return [
            size           : attrs.size(),
            creationTime   : attrs.creationTime(),
            lastModifiedTime: attrs.lastModifiedTime(),
            lastAccessTime : attrs.lastAccessTime(),
            isRegularFile  : attrs.isRegularFile(),
            isDirectory    : attrs.isDirectory(),
            isSymbolicLink : attrs.isSymbolicLink(),
            isOther        : attrs.isOther(),
            fileKey        : attrs.fileKey(),
        ] as Map<String, Object>
    }

    @Override
    def <V extends FileAttributeView> V getFileAttributeView(Path path, Class<V> type, LinkOption... options) {
        return null
    }

    @Override
    void setAttribute(Path path, String attribute, Object value, LinkOption... options) throws IOException {
        throw new UnsupportedOperationException('setAttribute not supported by DRS file system')
    }

    // -------------------------------------------------------------------------
    // Unsupported mutating operations
    // -------------------------------------------------------------------------

    @Override
    OutputStream newOutputStream(Path path, OpenOption... options) throws IOException {
        throw new UnsupportedOperationException('Write not supported by DRS file system')
    }

    @Override
    DirectoryStream<Path> newDirectoryStream(Path dir, DirectoryStream.Filter<? super Path> filter) throws IOException {
        throw new UnsupportedOperationException('Directory listing not supported by DRS file system')
    }

    @Override
    void createDirectory(Path dir, FileAttribute<?>... attrs) throws IOException {
        throw new UnsupportedOperationException('createDirectory not supported by DRS file system')
    }

    @Override
    void delete(Path path) throws IOException {
        throw new UnsupportedOperationException('delete not supported by DRS file system')
    }

    @Override
    void copy(Path source, Path target, CopyOption... options) throws IOException {
        throw new UnsupportedOperationException('copy not supported by DRS file system')
    }

    @Override
    void move(Path source, Path target, CopyOption... options) throws IOException {
        throw new UnsupportedOperationException('move not supported by DRS file system')
    }

    @Override
    boolean isSameFile(Path path, Path path2) throws IOException {
        path == path2
    }

    @Override
    boolean isHidden(Path path) throws IOException { false }

    @Override
    FileStore getFileStore(Path path) throws IOException {
        throw new UnsupportedOperationException('FileStore not supported by DRS file system')
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static void checkDrsPath(Path path) {
        if (path.class != DrsPath)
            throw new ProviderMismatchException()
    }

    /**
     * Create a {@link DrsClient} for the host of {@code drsUri}, with the
     * optional auth credentials from {@code nextflow.config}: a Bearer token
     * ({@code accessToken}), or HTTP Basic credentials ({@code username} /
     * {@code password}) for DRS servers that gate the metadata API with Basic
     * auth instead. When both are set, the Bearer token takes precedence.
     *
     * When {@code drs.hosts} is set, only the credentials listed there for the
     * host are used: a {@code drs://} URI can come from an untrusted
     * samplesheet, so an unlisted host gets no credentials. Otherwise every
     * host gets the global credentials from the {@code drs} scope.
     *
     * The metadata API scheme defaults to {@code https}; set
     * {@code drs.metadataScheme = 'http'} in {@code nextflow.config} to target
     * a plain-HTTP DRS server (e.g. a local instance during development).
     *
     * A host in {@code drs.hosts} can have GA4GH Passports too, which are sent as
     * well as a token or password. There is no global option for them.
     *
     * Falls back gracefully when no Nextflow session is active (e.g. in tests).
     */
    protected DrsClient newDrsClient(URI drsUri) {
        final config = drsConfig()
        final metadataScheme = (config.get('metadataScheme') as String) ?: 'https'
        final hosts = config.get('hosts')
        final hasGlobalCredentials = config.get('accessToken') || (config.get('username') && config.get('password'))

        Map credentials = config
        if (hosts) {
            credentials = hostCredentials(hosts, drsUri, metadataScheme)
            if (credentials == null && hasGlobalCredentials)
                log.warn1("[DRS] Not sending the global `drs` credentials to '${hostAndPort(drsUri)}', because `drs.hosts` is set and doesn't list it")
        }
        else if (hasGlobalCredentials) {
            warnIfSharedCredentials(hostAndPort(drsUri))
        }
        return new DrsClient(credentials?.get('accessToken') as String, metadataScheme, credentials?.get('username') as String, credentials?.get('password') as String,
            hosts ? passports(credentials?.get('passport')) : null)
    }

    /** One Passport or a list of them. Only {@code drs.hosts} has them, so that no other host is sent one. */
    private static List<String> passports(Object value) {
        return (value instanceof Collection ? (Collection) value : [value]).findAll().collect { it.toString().trim() }
    }

    private static Map drsConfig() {
        final config = (Global.session as Session)?.config?.get('drs')
        return config instanceof Map ? (Map) config : Collections.emptyMap()
    }

    /**
     * Find the entry of {@code drs.hosts} for the host of a {@code drs://} URI.
     * An entry with a port applies to that port only, and is preferred over one
     * without, which applies to any port.
     *
     * Messages name hosts and options only, never their values.
     *
     * @return the entry, or {@code null} when the host isn't listed
     */
    private static Map hostCredentials(Object hosts, URI drsUri, String metadataScheme) {
        if (hosts !instanceof Map)
            throw new IllegalArgumentException("Invalid `drs.hosts` config option -- expected a block for each host")

        final defaultPort = metadataScheme == 'http' ? 80 : 443
        final port = drsUri.port > 0 ? drsUri.port : defaultPort
        Map result = null
        for (Map.Entry entry : ((Map) hosts).entrySet()) {
            final name = entry.key as String
            final server = parseHost(name, 'drs.hosts')
            if (entry.value !instanceof Map)
                throw new IllegalArgumentException("Invalid `drs.hosts` config option for '${name}' -- expected a block with `accessToken`, `passport`, or `username` and `password`")
            final value = (Map) entry.value
            for (Object option : value.keySet()) {
                if (option.toString() !in HOST_OPTIONS)
                    log.warn1("Unrecognized config option 'drs.hosts.'${name}'.${option}'")
            }
            if (!server.host.equalsIgnoreCase(drsUri.host))
                continue
            if (server.port == port)
                return value
            if (server.port == -1)
                result = value
        }
        return result
    }

    /** Parse a host name with an optional port, such as a key of {@code drs.hosts} */
    protected static URI parseHost(String name, String option) {
        URI uri = null
        try {
            uri = new URI("${SCHEME}://${name}")
        }
        catch (URISyntaxException ignored) { }
        // Anything else, such as a URL, would never match the intended host
        if (!uri?.host || uri.userInfo != null || uri.path || uri.query != null || uri.fragment != null)
            throw new IllegalArgumentException("Invalid host '${name.replaceAll('.*@', '...@')}' in the `${option}` config option -- expected a host name with an optional port, e.g. 'drs.example.org' or 'drs.example.org:8080'")
        return uri
    }

    /** Warn, once for each further host, when the global credentials go to more than one. */
    private void warnIfSharedCredentials(String host) {
        synchronized (globalCredentialsHosts) {
            if (globalCredentialsHosts.add(host) && globalCredentialsHosts.size() > 1)
                log.warn("[DRS] Sending the global `drs` credentials to '${host}' as well as '${globalCredentialsHosts.first()}' -- list each host's credentials in `drs.hosts` to send them only to that host")
        }
    }

    private static String hostAndPort(URI uri) {
        final port = uri.port > 0 ? ":${uri.port}" : ''
        return "${uri.host?.toLowerCase()}${port}"
    }
}
