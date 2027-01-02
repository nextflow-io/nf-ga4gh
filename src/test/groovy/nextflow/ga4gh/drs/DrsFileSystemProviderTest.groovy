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

import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.core.WireMockConfiguration
import nextflow.Global
import nextflow.Session
import org.junit.Rule
import spock.lang.Shared
import spock.lang.Specification
import spock.lang.Unroll
import test.OutputCapture

import java.nio.file.Files

import static com.github.tomakehurst.wiremock.client.WireMock.*

/**
 * Integration-style tests for {@link DrsFileSystemProvider} using a real
 * embedded HTTP server (WireMock) to stub DRS metadata and download endpoints.
 *
 * These tests exercise the full path from {@code drs://} URI → DRS metadata
 * resolution → file download, without mocking any of our own code.
 *
 * Two resolution paths are covered:
 * <ol>
 *   <li>Inline {@code access_url}: the DRS object carries the download URL
 *       directly in the first response — no second HTTP hop.</li>
 *   <li>{@code access_id} second hop: the first response carries only an
 *       {@code access_id}; a second request to
 *       {@code /ga4gh/drs/v1/objects/{id}/access/{access_id}}
 *       returns the final download URL.</li>
 * </ol>
 */
class DrsFileSystemProviderTest extends Specification {

    @Rule
    OutputCapture capture = new OutputCapture()

    @Shared
    WireMockServer wireMock

    // A second DRS host, for the tests of which host gets which credentials
    @Shared
    WireMockServer otherServer

    // WireMock binds to a random free port so tests don't collide with other services
    @Shared
    int port

    def setupSpec() {
        wireMock = new WireMockServer(WireMockConfiguration.options().dynamicPort())
        wireMock.start()
        port = wireMock.port()
        otherServer = new WireMockServer(WireMockConfiguration.options().dynamicPort())
        otherServer.start()
    }

    def cleanupSpec() {
        wireMock.stop()
        otherServer.stop()
    }

    def cleanup() {
        // Reset stubs between tests so they don't interfere with each other
        wireMock.resetAll()
        otherServer.resetAll()
        Global.session = null
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /** Read a DrsPath to a String via Files.readString (exercises newByteChannel). */
    private String readDrsPath(DrsPath path) {
        Files.readString(path)
    }

    /** Build a DrsPath rooted at the WireMock server. */
    private DrsPath drsPath(String objectId) {
        def provider = new DrsFileSystemProvider() {
            // Use plain HTTP so WireMock (non-TLS) can serve the metadata requests
            @Override
            protected DrsClient newDrsClient(URI drsUri) { new DrsClient(null, 'http') }
        }
        def fs = new DrsFileSystem(provider, new URI("drs://localhost:${port}"))
        new DrsPath(fs, "/${objectId}")
    }

    // -------------------------------------------------------------------------
    // Path 1: inline access_url — single HTTP hop
    // -------------------------------------------------------------------------

    def 'should read file via inline access_url (single hop)'() {
        given: 'DRS object endpoint returns an inline https access_url'
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj-inline'))
            .willReturn(okJson("""{
                "id": "obj-inline",
                "self_uri": "drs://localhost:${port}/obj-inline",
                "access_methods": [{
                    "type": "https",
                    "access_url": { "url": "http://localhost:${port}/download/obj-inline" }
                }]
            }""")))

        and: 'the download endpoint serves the file content'
        wireMock.stubFor(get(urlEqualTo('/download/obj-inline'))
            .willReturn(ok('hello from drs')))

        when:
        def content = readDrsPath(drsPath('obj-inline'))

        then:
        content == 'hello from drs'

        and: 'exactly one DRS metadata request was made'
        wireMock.verify(1, getRequestedFor(urlEqualTo('/ga4gh/drs/v1/objects/obj-inline')))
        wireMock.verify(1, getRequestedFor(urlEqualTo('/download/obj-inline')))
    }

    def 'should prefer https access_url over s3 when both are present'() {
        given:
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj-multi'))
            .willReturn(okJson("""{
                "id": "obj-multi",
                "access_methods": [
                    { "type": "s3",    "access_id": "s3-id" },
                    { "type": "https", "access_url": { "url": "http://localhost:${port}/download/preferred" } }
                ]
            }""")))
        wireMock.stubFor(get(urlEqualTo('/download/preferred'))
            .willReturn(ok('preferred content')))

        when:
        def content = readDrsPath(drsPath('obj-multi'))

        then:
        content == 'preferred content'

        and: 'the /access/ endpoint was never called'
        wireMock.verify(0, getRequestedFor(urlMatching('/ga4gh/drs/v1/objects/obj-multi/access/.*')))
    }

    // -------------------------------------------------------------------------
    // Path 2: access_id second hop — two HTTP hops
    // -------------------------------------------------------------------------

    def 'should read file via access_id second hop'() {
        given: 'DRS object endpoint returns only an access_id'
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj-twohop'))
            .willReturn(okJson("""{
                "id": "obj-twohop",
                "access_methods": [{
                    "type": "https",
                    "access_id": "token-abc123"
                }]
            }""")))

        and: 'the access endpoint resolves the access_id to a download URL'
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj-twohop/access/token-abc123'))
            .willReturn(okJson("""{ "url": "http://localhost:${port}/download/obj-twohop" }""")))

        and: 'the download endpoint serves the file content'
        wireMock.stubFor(get(urlEqualTo('/download/obj-twohop'))
            .willReturn(ok('two hop content')))

        when:
        def content = readDrsPath(drsPath('obj-twohop'))

        then:
        content == 'two hop content'

        and: 'both DRS hops were made exactly once'
        wireMock.verify(1, getRequestedFor(urlEqualTo('/ga4gh/drs/v1/objects/obj-twohop')))
        wireMock.verify(1, getRequestedFor(urlEqualTo('/ga4gh/drs/v1/objects/obj-twohop/access/token-abc123')))
    }

    // -------------------------------------------------------------------------
    // Auth header forwarding
    // -------------------------------------------------------------------------

    def 'should forward Authorization header from resolved AccessUrl to download'() {
        given: 'DRS returns an access_url with an Authorization header'
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj-auth'))
            .willReturn(okJson("""{
                "id": "obj-auth",
                "access_methods": [{
                    "type": "https",
                    "access_url": {
                        "url": "http://localhost:${port}/download/obj-auth",
                        "headers": { "Authorization": "Bearer secret-token" }
                    }
                }]
            }""")))
        wireMock.stubFor(get(urlEqualTo('/download/obj-auth'))
            .withHeader('Authorization', equalTo('Bearer secret-token'))
            .willReturn(ok('auth-gated content')))

        when:
        def content = readDrsPath(drsPath('obj-auth'))

        then:
        content == 'auth-gated content'
    }

    def 'should send bearer token to DRS metadata endpoint when configured'() {
        given: 'a provider configured with a bearer token'
        def provider = new DrsFileSystemProvider() {
            @Override
            protected DrsClient newDrsClient(URI drsUri) { new DrsClient('my-drs-token', 'http') }
        }
        def fs = new DrsFileSystem(provider, new URI("drs://localhost:${port}"))
        def path = new DrsPath(fs, '/obj-bearer')

        and:
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj-bearer'))
            .withHeader('Authorization', equalTo('Bearer my-drs-token'))
            .willReturn(okJson("""{
                "id": "obj-bearer",
                "access_methods": [{
                    "type": "https",
                    "access_url": { "url": "http://localhost:${port}/download/obj-bearer" }
                }]
            }""")))
        wireMock.stubFor(get(urlEqualTo('/download/obj-bearer'))
            .willReturn(ok('bearer content')))

        when:
        def content = Files.readString(path)

        then:
        content == 'bearer content'

        and: 'the Authorization header was sent to the DRS metadata endpoint'
        wireMock.verify(1, getRequestedFor(urlEqualTo('/ga4gh/drs/v1/objects/obj-bearer'))
            .withHeader('Authorization', equalTo('Bearer my-drs-token')))
    }

    def 'should send basic auth to DRS metadata endpoint when configured'() {
        given: 'a provider configured with basic auth credentials'
        def provider = new DrsFileSystemProvider() {
            @Override
            protected DrsClient newDrsClient(URI drsUri) { new DrsClient(null, 'http', 'drs-user', 'drs-pass') }
        }
        def fs = new DrsFileSystem(provider, new URI("drs://localhost:${port}"))
        def path = new DrsPath(fs, '/obj-basic')

        and: 'drs-user:drs-pass base64-encoded'
        final expectedHeader = "Basic ${Base64.encoder.encodeToString('drs-user:drs-pass'.bytes)}"
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj-basic'))
            .withHeader('Authorization', equalTo(expectedHeader))
            .willReturn(okJson("""{
                "id": "obj-basic",
                "access_methods": [{
                    "type": "https",
                    "access_url": { "url": "http://localhost:${port}/download/obj-basic" }
                }]
            }""")))
        wireMock.stubFor(get(urlEqualTo('/download/obj-basic'))
            .willReturn(ok('basic-auth content')))

        when:
        def content = Files.readString(path)

        then:
        content == 'basic-auth content'

        and: 'the Authorization header was sent to the DRS metadata endpoint'
        wireMock.verify(1, getRequestedFor(urlEqualTo('/ga4gh/drs/v1/objects/obj-basic'))
            .withHeader('Authorization', equalTo(expectedHeader)))
    }

    def 'should prefer bearer token over basic auth when both are configured'() {
        given:
        def provider = new DrsFileSystemProvider() {
            @Override
            protected DrsClient newDrsClient(URI drsUri) { new DrsClient('my-drs-token', 'http', 'drs-user', 'drs-pass') }
        }
        def fs = new DrsFileSystem(provider, new URI("drs://localhost:${port}"))
        def path = new DrsPath(fs, '/obj-both')

        and:
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj-both'))
            .withHeader('Authorization', equalTo('Bearer my-drs-token'))
            .willReturn(okJson("""{
                "id": "obj-both",
                "access_methods": [{
                    "type": "https",
                    "access_url": { "url": "http://localhost:${port}/download/obj-both" }
                }]
            }""")))
        wireMock.stubFor(get(urlEqualTo('/download/obj-both'))
            .willReturn(ok('bearer-wins content')))

        when:
        def content = Files.readString(path)

        then:
        content == 'bearer-wins content'
    }

    // -------------------------------------------------------------------------
    // Which host gets which credentials
    // -------------------------------------------------------------------------

    /** A provider that reads its options from the {@code drs} scope of the session config. */
    private DrsFileSystemProvider providerWithConfig(Map drs) {
        Global.session = Mock(Session) { getConfig() >> [drs: [metadataScheme: 'http'] + drs] }
        new DrsFileSystemProvider()
    }

    /** The captured log without WireMock's own, which shows the requests it gets. */
    private String pluginLog() {
        capture.toString().readLines().findAll { it.contains('nextflow.') }.join('\n')
    }

    private static String basic(String credentials) {
        "Basic ${Base64.encoder.encodeToString(credentials.bytes)}"
    }

    /** Read an object that takes both metadata requests, and return the Authorization header of each. */
    private static List<String> authorizationSentTo(WireMockServer server, DrsFileSystemProvider provider, String host) {
        server.resetAll()
        server.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj'))
            .willReturn(okJson('{"access_methods": [{"type": "https", "access_id": "a1"}]}')))
        server.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj/access/a1'))
            .willReturn(okJson("""{"url": "http://${host}/download/obj"}""")))
        server.stubFor(get(urlEqualTo('/download/obj'))
            .willReturn(ok('content')))
        final path = provider.getPath(new URI("drs://${host}/obj"))
        assert Files.readString(path) == 'content'
        Files.size(path)
        final requests = server.findAll(getRequestedFor(urlMatching('/ga4gh/.*')))
        assert requests.size() == 3
        return requests.collect { it.getHeader('Authorization') }.unique()
    }

    def 'should send each host only its own credentials'() {
        given:
        def provider = providerWithConfig(hosts: [
            'localhost': [accessToken: 'token-one'],
            '127.0.0.1': [username: 'user-two', password: 'pass-two'],
        ])

        expect:
        authorizationSentTo(wireMock, provider, "localhost:${port}") == ['Bearer token-one']
        authorizationSentTo(otherServer, provider, "127.0.0.1:${otherServer.port()}") == [basic('user-two:pass-two')]
        !pluginLog().contains('WARN')
    }

    @Unroll
    def 'should send no credentials to an unlisted host, with global options #global'() {
        given:
        def provider = providerWithConfig(global + [hosts: ['drs.example.org': [accessToken: 'token-one']]])

        expect:
        authorizationSentTo(wireMock, provider, "${host}:${port}") == [null]

        and: 'say so once if there are global credentials, without showing any'
        pluginLog().count("Not sending the global `drs` credentials to '${host}:${port}'") == warnings
        !pluginLog().contains('token-one')
        !pluginLog().contains('global-secret')

        where:
        global                                      | host        | warnings
        [:]                                         | 'localhost' | 0
        [accessToken: 'global-secret']              | 'localhost' | 1
        [username: 'me', password: 'global-secret'] | '127.0.0.1' | 1
    }

    def 'should not fall back to the global credentials for a listed host without any'() {
        given:
        def provider = providerWithConfig(accessToken: 'global-secret', hosts: ['localhost': [:]])

        expect:
        authorizationSentTo(wireMock, provider, "localhost:${port}") == [null]
    }

    def 'should send a Passport only to the host in drs.hosts that has it'() {
        given:
        def provider = providerWithConfig(passport: 'for-all', hosts: ['localhost': [passport: PASSPORT], '127.0.0.1': [accessToken: 'x']])

        expect:
        provider.newDrsClient(new URI('drs://localhost/obj')).@passports == EXPECTED
        !provider.newDrsClient(new URI('drs://127.0.0.1/obj')).@passports
        !provider.newDrsClient(new URI('drs://other.example.org/obj')).@passports
        !providerWithConfig(passport: 'for-all').newDrsClient(new URI('drs://localhost/obj')).@passports

        where:
        PASSPORT     | EXPECTED
        'one\n'      | ['one']
        ['one', 'b'] | ['one', 'b']
    }

    def 'should prefer the bearer token of a host over its basic auth'() {
        given:
        def provider = providerWithConfig(hosts: ['localhost': [accessToken: 'token-one', username: 'me', password: 'pass']])

        expect:
        authorizationSentTo(wireMock, provider, "localhost:${port}") == ['Bearer token-one']
    }

    @Unroll
    def 'should match drs.hosts entry #entry to #uri: #matches'() {
        given:
        def provider = providerWithConfig(metadataScheme: scheme, hosts: [(entry): [accessToken: 'token-one']])

        expect:
        (provider.newDrsClient(new URI(uri)).@bearerToken == 'token-one') == matches

        where:
        entry                  | scheme  | uri                               | matches
        'drs.example.org'      | 'https' | 'drs://drs.example.org/obj'       | true
        'DRS.Example.org'      | 'https' | 'drs://drs.EXAMPLE.org/obj'       | true
        'drs.example.org'      | 'https' | 'drs://drs.example.org:8080/obj'  | true
        'drs.example.org:8080' | 'https' | 'drs://drs.example.org:8080/obj'  | true
        'drs.example.org:8080' | 'https' | 'drs://drs.example.org/obj'       | false
        'drs.example.org:8080' | 'https' | 'drs://drs.example.org:8081/obj'  | false
        'drs.example.org:443'  | 'https' | 'drs://drs.example.org/obj'       | true
        'drs.example.org:80'   | 'http'  | 'drs://drs.example.org/obj'       | true
        '[::1]:8080'           | 'https' | 'drs://[::1]:8080/obj'            | true
        'example.org'          | 'https' | 'drs://drs.example.org/obj'       | false
        'drs.example.org'      | 'https' | 'drs://drs.example.org.evil.com/' | false
        'drs.example.org'      | 'https' | 'drs://drs.example.org@evil.com/' | false
        'drs.example.org'      | 'https' | 'drs://drsXexample.org/obj'       | false
    }

    def 'should prefer the drs.hosts entry with the port of the URI'() {
        given:
        def provider = providerWithConfig(hosts: [
            'localhost:8080': [accessToken: 'token-8080'],
            'localhost'     : [accessToken: 'token-any'],
        ])

        expect:
        provider.newDrsClient(new URI('drs://localhost:8080/obj')).@bearerToken == 'token-8080'
        provider.newDrsClient(new URI('drs://localhost:9090/obj')).@bearerToken == 'token-any'
    }

    @Unroll
    def 'should reject the invalid drs.hosts #hosts without showing secrets'() {
        when:
        providerWithConfig(hosts: hosts).newDrsClient(new URI('drs://drs.example.org/obj'))

        then:
        def e = thrown(IllegalArgumentException)
        e.message.contains('drs.hosts')
        !e.message.contains('secret')

        where:
        hosts << [
            'secret',
            [accessToken: 'secret'],
            ['https://drs.example.org': [accessToken: 'secret']],
            ['drs.example.org/path': [accessToken: 'secret']],
            ['me:secret@drs.example.org': [:]],
            ['*.example.org': [accessToken: 'secret']],
        ]
    }

    def 'should warn about an unknown option of a host'() {
        when:
        providerWithConfig(hosts: ['drs.example.org': [acessToken: 'secret']]).newDrsClient(new URI('drs://drs.example.org/obj'))

        then:
        pluginLog().contains("Unrecognized config option 'drs.hosts.'drs.example.org'.acessToken'")
        !pluginLog().contains('secret')
    }

    def 'should send the global credentials to every host and warn from the second'() {
        given:
        def provider = providerWithConfig(accessToken: 'global-secret')

        expect: 'no warning for a single host, however many requests it gets'
        authorizationSentTo(wireMock, provider, "localhost:${port}") == ['Bearer global-secret']
        !pluginLog().contains('Sending the global')

        and: 'one warning for another'
        authorizationSentTo(otherServer, provider, "127.0.0.1:${otherServer.port()}") == ['Bearer global-secret']
        authorizationSentTo(wireMock, provider, "localhost:${port}") == ['Bearer global-secret']
        pluginLog().count('Sending the global') == 1
        pluginLog().contains("to '127.0.0.1:${otherServer.port()}' as well as 'localhost:${port}'")
        !pluginLog().contains('global-secret')
    }

    def 'should not send the credentials on to a host the server redirects to'() {
        given:
        def provider = providerWithConfig(hosts: ['localhost': [accessToken: 'token-one']])
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj'))
            .willReturn(temporaryRedirect("http://127.0.0.1:${otherServer.port()}/moved")))
        otherServer.stubFor(get(urlEqualTo('/moved'))
            .willReturn(okJson('{"size": 42}')))

        expect:
        Files.size(provider.getPath(new URI("drs://localhost:${port}/obj"))) == 42

        and:
        wireMock.verify(1, getRequestedFor(anyUrl()).withHeader('Authorization', equalTo('Bearer token-one')))
        otherServer.verify(1, getRequestedFor(urlEqualTo('/moved')).withoutHeader('Authorization'))
    }

    // -------------------------------------------------------------------------
    // TES pass-through invariant
    // -------------------------------------------------------------------------

    def 'toUri should return the original drs:// URI for TES pass-through'() {
        // This is the core invariant that lets TesTaskHandler.inItem() pass
        // drs:// URIs directly to TesInput.url without any pre-resolution.
        when:
        def path = drsPath('314159')

        then:
        path.toUri() == new URI("drs://localhost:${port}/314159")
        path.toUri().scheme == 'drs'

        and: 'no HTTP requests were made — resolution is lazy'
        wireMock.verify(0, getRequestedFor(anyUrl()))
    }

    // -------------------------------------------------------------------------
    // Error handling
    // -------------------------------------------------------------------------

    def 'should throw IOException when DRS server returns 404'() {
        given:
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/missing'))
            .willReturn(notFound().withBody('{"msg": "object not found"}')))

        when:
        readDrsPath(drsPath('missing'))

        then:
        def e = thrown(IOException)
        e.message.contains('404')
    }

    def 'should throw IOException when DRS server returns 500'() {
        given:
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/broken'))
            .willReturn(serverError().withBody('internal error')))

        when:
        readDrsPath(drsPath('broken'))

        then:
        def e = thrown(IOException)
        e.message.contains('500')
    }

    def 'should throw IOException when access_methods list is empty'() {
        given:
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/no-methods'))
            .willReturn(okJson('{"id": "no-methods", "access_methods": []}')))

        when:
        readDrsPath(drsPath('no-methods'))

        then:
        def e = thrown(IOException)
        e.message.contains('no access_methods')
    }

    def 'should throw UnsupportedOperationException on write attempt'() {
        when:
        def provider = new DrsFileSystemProvider()
        def fs = new DrsFileSystem(provider, new URI("drs://localhost:${port}"))
        provider.newOutputStream(new DrsPath(fs, '/obj'))

        then:
        thrown(UnsupportedOperationException)
    }

    // -------------------------------------------------------------------------
    // Access URLs other than HTTP(S), and download errors
    // -------------------------------------------------------------------------

    def 'should read a file:// access_url'() {
        given:
        def file = Files.createTempFile('drs-', '.txt')
        file.text = 'hello from a file'
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj-file'))
            .willReturn(okJson("""{
                "id": "obj-file",
                "access_methods": [{ "type": "file", "access_url": { "url": "${file.toUri()}" } }]
            }""")))

        expect:
        readDrsPath(drsPath('obj-file')) == 'hello from a file'
        drsPath('obj-file').newInputStream().text == 'hello from a file'

        cleanup:
        Files.deleteIfExists(file)
    }

    def 'should name the missing plugin for an access_url Nextflow has no file system for'() {
        given:
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj-s3'))
            .willReturn(okJson("""{
                "id": "obj-s3",
                "access_methods": [{ "type": "s3", "access_url": { "url": "s3://bucket/key.txt" } }]
            }""")))

        when:
        readDrsPath(drsPath('obj-s3'))

        then:
        def e = thrown(IOException)
        e.message.contains('s3://bucket/key.txt')
        e.message.contains('nf-amazon')
    }

    def 'should report a failed download without the presigned query'() {
        given:
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj-denied'))
            .willReturn(okJson("""{
                "id": "obj-denied",
                "access_methods": [{
                    "type": "https",
                    "access_url": { "url": "http://localhost:${port}/download/obj-denied?X-Amz-Signature=secret" }
                }]
            }""")))
        wireMock.stubFor(get(urlPathEqualTo('/download/obj-denied'))
            .willReturn(aResponse().withStatus(403).withBody('expired')))

        when:
        readDrsPath(drsPath('obj-denied'))

        then:
        def e = thrown(IOException)
        e.message.contains('HTTP 403')
        e.message.contains('expired')
        !e.message.contains('secret')
    }

    def 'should read a large object intact'() {
        given:
        def bytes = new byte[3 * 1024 * 1024 + 17]
        new Random(42).nextBytes(bytes)
        wireMock.stubFor(get(urlEqualTo('/ga4gh/drs/v1/objects/obj-large'))
            .willReturn(okJson("""{
                "id": "obj-large",
                "access_methods": [{ "type": "https", "access_url": { "url": "http://localhost:${port}/download/obj-large" } }]
            }""")))
        wireMock.stubFor(get(urlEqualTo('/download/obj-large'))
            .willReturn(aResponse().withStatus(200).withBody(bytes)))

        expect:
        Files.readAllBytes(drsPath('obj-large')) == bytes
        drsPath('obj-large').newInputStream().bytes == bytes
    }
}
