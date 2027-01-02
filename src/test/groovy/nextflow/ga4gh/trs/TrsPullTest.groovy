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
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream

import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.core.WireMockConfiguration
import groovy.json.JsonOutput
import nextflow.exception.AbortOperationException
import spock.lang.Specification
import spock.lang.TempDir

import static com.github.tomakehurst.wiremock.client.WireMock.*

class TrsPullTest extends Specification {

    static final Map<String, String> FILES = ['nextflow.config': 'params.a = 1\n', 'main.nf': 'workflow {}\n', 'bin/tool.sh': 'echo hi\n']

    @TempDir Path temp

    WireMockServer server = new WireMockServer(WireMockConfiguration.options().dynamicPort())

    def setup() { server.start() }

    def cleanup() { server.stop() }

    static Map listed(String path, String text, String type = 'SECONDARY_DESCRIPTOR') {
        return [path: path, file_type: type, checksum: [type: 'sha-256', checksum: MessageDigest.getInstance('SHA-256').digest(text.bytes).encodeHex().toString()]]
    }

    TrsVersion registry(List<Map> listing, Map<String, String> files) {
        final bytes = new ByteArrayOutputStream()
        new ZipOutputStream(bytes).withCloseable { zip ->
            files.each { name, text ->
                zip.putNextEntry(new ZipEntry(name))
                zip.write(text.bytes)
            }
        }
        server.stubFor(get(urlPathMatching('/trs/tools/.*/NFL/files')).willReturn(okJson(JsonOutput.toJson(listing))))
        server.stubFor(get(urlPathMatching('/trs/tools/.*/NFL/files')).withQueryParam('format', equalTo('zip')).willReturn(ok().withBody(bytes.toByteArray())))
        return TrsVersion.parse("http://localhost:${server.port()}/trs/tools/%23workflow%2Fa/versions/1.0")
    }

    def 'should understand the address of a workflow version'() {
        given:
        def version = TrsVersion.parse(ADDRESS)

        expect:
        version.filesUrl == URL_
        version.folder == FOLDER
        version.gitCommand == GIT

        where:
        ADDRESS                                                                                       | FOLDER      | GIT                                                         | URL_
        'trs://workflowhub.eu/123/2'                                                                  | '123'       | null                                                        | 'https://workflowhub.eu/ga4gh/trs/v2/tools/123/versions/2/NFL/files'
        'trs://dockstore.org/%23workflow%2Fgithub.com%2Fnf-core%2Fmethylseq/2.6.0'                    | 'methylseq' | 'nextflow run https://github.com/nf-core/methylseq -r 2.6.0' | 'https://dockstore.org/api/ga4gh/trs/v2/tools/%23workflow%2Fgithub.com%2Fnf-core%2Fmethylseq/versions/2.6.0/NFL/files'
        'trs://dockstore.org/#workflow/github.com/nf-core/methylseq/2.6.0'                            | 'methylseq' | 'nextflow run https://github.com/nf-core/methylseq -r 2.6.0' | 'https://dockstore.org/api/ga4gh/trs/v2/tools/%23workflow%2Fgithub.com%2Fnf-core%2Fmethylseq/versions/2.6.0/NFL/files'
        'https://example.org/x/ga4gh/trs/v2/tools/a%2Fb/versions/feature%2Fc'                         | 'b'         | null                                                        | 'https://example.org/x/ga4gh/trs/v2/tools/a%2Fb/versions/feature%2Fc/NFL/files'
    }

    def 'should reject what is not the address of a version'() {
        when:
        TrsPull.run([ADDRESS])

        then:
        thrown(AbortOperationException)

        where:
        ADDRESS << ['', 'nf-core/rnaseq', 'trs://dockstore.org/only-an-id', 'https://github.com/nf-core/rnaseq']
    }

    def 'should download the files, check them and make programs executable'() {
        given:
        def dir = temp.resolve('new/flow')
        // the registry lists a file of its own that its download lacks
        def version = registry(FILES.collect { name, text -> listed(name, text) } + [listed('.registry.yml', 'x', 'OTHER')], FILES + ['LICENSE': 'free'])

        expect:
        TrsPull.pull(version, dir) == [files: 4, checked: 3]
        and:
        FILES.every { name, text -> dir.resolve(name).text == text }
        Files.isExecutable(dir.resolve('bin/tool.sh'))
        !Files.isExecutable(dir.resolve('main.nf'))
        dir.parent.toFile().list() as List == ['flow']
    }

    def 'should leave nothing behind when the download is not right'() {
        given:
        def version = registry(LISTING, CONTENT)

        when:
        TrsPull.pull(version, temp.resolve('flow'))

        then:
        def e = thrown(AbortOperationException)
        e.message.contains(MESSAGE)
        temp.toFile().list().length == 0
        !Files.exists(temp.resolveSibling('outside'))

        where:
        LISTING                         | CONTENT                                 | MESSAGE
        [listed('main.nf', 'a')]        | ['main.nf': 'b']                        | "doesn't match its checksum"
        [listed('main.nf', 'a')]        | ['nextflow.config': 'b']                | 'lacks files that it lists: main.nf'
        [listed('main.nf', 'a')]        | ['main.nf': 'a', '../../outside': 'b']  | 'outside of its folder'
        []                              | [:]                                     | 'no Nextflow files'
        [listed('https://a.b/x.nf', 'a')] | [:]                                   | "by URL, without their place in the workflow"
        (1..7).collect { listed("${it}.nf".toString(), 'a') } | [:]               | 'lists: 1.nf, 2.nf, 3.nf, 4.nf, 5.nf and 2 more'
    }

    def 'should not touch a folder that exists'() {
        given:
        def mine = Files.createDirectory(temp.resolve('flow')).resolve('main.nf')
        mine.text = 'mine'

        when:
        TrsPull.pull(registry([listed('main.nf', 'a')], ['main.nf': 'a']), temp.resolve('flow'))

        then:
        thrown(AbortOperationException)
        mine.text == 'mine'
    }

    def 'should say that the registry has no such version'() {
        when:
        TrsPull.run(["http://localhost:${server.port()}/trs/tools/a/versions/1".toString(), temp.resolve('flow').toString()])

        then:
        def e = thrown(AbortOperationException)
        e.message.contains('no such workflow version')
    }
}
