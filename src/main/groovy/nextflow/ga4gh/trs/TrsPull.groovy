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

package nextflow.ga4gh.trs

import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.util.zip.ZipInputStream

import groovy.json.JsonSlurper
import groovy.transform.CompileStatic
import nextflow.exception.AbortOperationException
import nextflow.extension.FilesEx

/**
 * {@code nextflow plugin nf-ga4gh:trs-pull}: downloads a workflow version from a
 * GA4GH Tool Registry Service (TRS), such as Dockstore or WorkflowHub.
 *
 * It is a command of its own because Nextflow looks for the pipeline to run before
 * it loads the pipeline's plugins, so a plugin can't make {@code nextflow run} take
 * a {@code trs://} URI.
 *
 * @author nf-ga4gh contributors
 */
@CompileStatic
class TrsPull {

    static final String USAGE = 'usage: nextflow plugin nf-ga4gh:trs-pull <trs://server/id/version> [folder]'

    /** The digests of the checksum types that TRS registries use */
    private static final Map<String, String> DIGESTS = ['sha-256': 'SHA-256', sha256: 'SHA-256', 'sha-1': 'SHA-1', sha1: 'SHA-1', 'sha-512': 'SHA-512', sha512: 'SHA-512', md5: 'MD5']

    static void run(List<String> args) {
        if( args.size() !in [1, 2] )
            throw new AbortOperationException(USAGE)
        final TrsVersion version
        try {
            version = TrsVersion.parse(args[0])
        }
        catch( IllegalArgumentException e ) {
            throw new AbortOperationException(e.message)
        }
        final dir = Path.of(args[1] ?: version.folder)
        final result = pull(version, dir)

        println "Downloaded ${result.files} files of ${version.id} ${version.name} to $dir, ${result.checked} of them checked against the registry's checksums"
        // Dockstore's copy of nf-core/fetchngs, for one, lacks files that it can't run without
        if( version.gitCommand )
            println "To run it, use its Git repository, as the registry may not have every file:\n\n    ${version.gitCommand}\n\nOr try the downloaded copy:"
        else
            println "Run it with:"
        println "\n    nextflow run ${dir.absolute ? dir : "./$dir"}\n"
    }

    /**
     * Download the files of a version to a new folder.
     *
     * @return how many there are, and how many of them have a checksum that was checked
     */
    static Map<String, Integer> pull(TrsVersion version, Path dir) {
        if( Files.exists(dir) )
            throw new AbortOperationException("$dir exists already -- remove it, or give the name of another folder")

        final checksums = new LinkedHashMap<String, Map>()
        final needed = new LinkedHashSet<String>()
        final listing = open(version.filesUrl, 'application/json').withCloseable { new JsonSlurper().parse(it) }
        for( final file : listing as List<Map> ) {
            checksums.put(file.path as String, file.checksum as Map)
            // the workflow's own files: Dockstore lists others that its download doesn't have
            if( file.file_type in ['PRIMARY_DESCRIPTOR', 'SECONDARY_DESCRIPTOR'] )
                needed.add(file.path as String)
        }
        if( !checksums )
            throw new AbortOperationException("The registry has no Nextflow files for ${version.id} ${version.name}")
        // as DDBJ's registry does, whose files have names such as modules_local_gtf2bed.nf
        final url = checksums.keySet().find { it.contains('://') }
        if( url )
            throw new AbortOperationException("The registry lists the files of ${version.id} ${version.name} by URL, without their place in the workflow, so they can't be put together: $url")

        // next to where it goes, so that the folder only appears once all is well
        final parent = dir.toAbsolutePath().parent
        Files.createDirectories(parent)
        final part = Files.createTempDirectory(parent, '.trs-pull-')
        try {
            final files = unzip(open("${version.filesUrl}?format=zip", 'application/zip'), part)
            final missing = needed - files
            if( missing )
                throw new AbortOperationException("The registry's download lacks files that it lists: ${missing.take(5).join(', ')}${missing.size() > 5 ? " and ${missing.size() - 5} more" : ''}")
            final checked = files.count { check(part, it, checksums[it]) } as int
            // TRS doesn't say which files are programs, which Nextflow needs to know of those in bin/
            for( final file : files ) {
                if( file.startsWith('bin/') || file.contains('/usr/bin/') )
                    part.resolve(file).toFile().setExecutable(true, false)
            }
            part.toFile().setReadable(true, false)
            part.toFile().setExecutable(true, false)
            Files.move(part, dir)
            return [files: files.size(), checked: checked]
        }
        finally {
            if( Files.exists(part) )
                FilesEx.deleteDir(part)
        }
    }

    private static boolean check(Path dir, String file, Map checksum) {
        final algorithm = DIGESTS[(checksum?.type as String)?.toLowerCase()]
        if( !algorithm || !checksum.checksum )
            return false
        final actual = MessageDigest.getInstance(algorithm).digest(Files.readAllBytes(dir.resolve(file))).encodeHex().toString()
        if( !actual.equalsIgnoreCase(checksum.checksum as String) )
            throw new AbortOperationException("The registry's download of $file doesn't match its checksum: expected ${checksum.checksum}, got $actual")
        return true
    }

    private static Set<String> unzip(InputStream stream, Path dir) {
        final result = new LinkedHashSet<String>()
        new ZipInputStream(stream).withCloseable { ZipInputStream zip ->
            for( def entry = zip.nextEntry; entry != null; entry = zip.nextEntry ) {
                final target = dir.resolve(entry.name).normalize()
                // such as ../../.bashrc
                if( !target.startsWith(dir) )
                    throw new AbortOperationException("The registry's download has a file outside of its folder: ${entry.name}")
                if( entry.directory ) {
                    Files.createDirectories(target)
                    continue
                }
                Files.createDirectories(target.parent)
                Files.copy(zip, target)
                result.add(dir.relativize(target).toString())
            }
        }
        return result
    }

    private static InputStream open(String url, String accept) {
        final connection = new URL(url).openConnection() as HttpURLConnection
        connection.connectTimeout = connection.readTimeout = 60_000
        connection.setRequestProperty('Accept', accept)
        final int status
        try {
            status = connection.responseCode
        }
        catch( IOException e ) {
            throw new AbortOperationException("Can't reach the registry at $url: ${e.message ?: e}", e)
        }
        if( status == 404 )
            throw new AbortOperationException("The registry has no such workflow version, or no Nextflow files for it: $url")
        if( status != 200 )
            throw new AbortOperationException("The registry answered with HTTP $status: $url")
        return connection.inputStream
    }
}
