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

import java.nio.file.FileSystems
import java.nio.file.FileVisitOption
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest

import groovy.transform.CompileStatic
import groovy.util.logging.Slf4j
import nextflow.Session
import nextflow.exception.AbortOperationException
import nextflow.extension.FilesEx
import nextflow.file.FileHelper
import nextflow.ga4gh.drs.config.DrsPublishConfig
import nextflow.trace.TraceObserverV2
import nextflow.trace.event.FilePublishEvent

/**
 * Registers each file that the pipeline publishes with a DRS server, once it is
 * in place. Only its metadata is sent: the bytes stay where they were published,
 * and the DRS server hands out their URL.
 *
 * It uses {@code POST /objects/register}, which is in the draft of DRS 1.6.
 *
 * Based on the work of Nicolas Vannieuwkerke (@nvnieuwk) in #5.
 *
 * @author nf-ga4gh contributors
 */
@Slf4j
@CompileStatic
class DrsPublishObserver implements TraceObserverV2 {

    /** The access method types of DRS that a published file can have, by the scheme of its URL */
    private static final List<String> SCHEMES = ['s3', 'gs', 'https', 'ftp', 'file']

    private final Session session
    private final DrsPublishConfig config
    private final URI server

    /** The `drs://` URI of each registered file, by its location */
    private final Map<String, String> registered = Collections.synchronizedMap(new TreeMap<String, String>())

    DrsPublishObserver(Session session, DrsPublishConfig config) {
        this.session = session
        this.config = config
        this.server = DrsFileSystemProvider.parseHost(config.server, 'drs.publish.server')
    }

    @Override
    void onFilePublish(FilePublishEvent event) {
        try {
            if (Files.isDirectory(event.target))
                registerFiles(event.target)
            else
                register(event.target)
        }
        catch (Exception e) {
            final message = "Can't register published file '${FilesEx.toUriString(event.target)}' with DRS server '${config.server}': ${e.message}"
            if (config.failOnError) {
                log.error(message)
                session.abort(new AbortOperationException(message, e))
            }
            else {
                log.warn(message)
            }
        }
    }

    private void registerFiles(Path dir) {
        final files = Files.walk(dir, FileVisitOption.FOLLOW_LINKS)
        try {
            for (Path file : files.iterator()) {
                if (Files.isRegularFile(file))
                    register(file)
            }
        }
        finally {
            files.close()
        }
    }

    private void register(Path file) {
        if (config.include != null && !config.include.any { matches(file, it) })
            return
        final candidate = newCandidate(file)
        final id = newClient().register(server, candidate)
        final uri = "drs://${server.authority}/${id}".toString()
        log.debug "[DRS] Registered ${FilesEx.toUriString(file)} as $uri"
        registered.put(FilesEx.toUriString(file), uri)
    }

    private static boolean matches(Path file, String glob) {
        final name = FileSystems.default.getPath(file.fileName.toString())
        return FileHelper.getPathMatcherFor("glob:$glob", FileSystems.default).matches(name)
    }

    protected DrsClient newClient() {
        return new DrsFileSystemProvider().newDrsClient(server)
    }

    /** What DRS needs to know of a file. The server adds the ID and the times. */
    protected Map newCandidate(Path file) {
        final url = FilesEx.toUriString(file)
        final scheme = url.startsWith('/') ? 'file' : url.substring(0, url.indexOf(':'))
        if (scheme !in SCHEMES)
            throw new IllegalArgumentException("DRS has no access method for `${scheme}://`")
        final Map result = [
            name          : file.fileName.toString(),
            size          : Files.size(file),
            checksums     : [[type: 'sha-256', checksum: sha256(file)]],
            access_methods: [[type: scheme, access_url: [url: url.startsWith('/') ? "file://$url".toString() : url]]],
        ]
        return result + config.fields
    }

    private static String sha256(Path file) {
        final digest = MessageDigest.getInstance('SHA-256')
        Files.newInputStream(file).withCloseable { stream ->
            final buffer = new byte[1 << 16]
            int n
            while ((n = stream.read(buffer)) > 0)
                digest.update(buffer, 0, n)
        }
        return digest.digest().encodeHex().toString()
    }

    @Override
    void onFlowComplete() {
        if (!registered)
            return
        log.info "Registered ${registered.size()} published file${registered.size() > 1 ? 's' : ''} with DRS server ${config.server}"
        if (!config.index)
            return
        try {
            final index = FileHelper.asPath(config.index).toAbsolutePath()
            Files.createDirectories(index.parent)
            index.text = 'drs_uri\tfile\n' + registered.collect { file, uri -> "$uri\t$file\n" }.join('')
        }
        catch (Exception e) {
            log.warn "Can't write the DRS index '${config.index}': ${e.message}"
        }
    }
}
