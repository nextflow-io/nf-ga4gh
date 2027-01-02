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

import java.nio.file.Files
import java.nio.file.Path

import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.core.WireMockConfiguration
import groovy.json.JsonSlurper
import nextflow.Global
import nextflow.Session
import nextflow.ga4gh.drs.config.DrsPublishConfig
import nextflow.trace.event.FilePublishEvent
import spock.lang.Specification
import spock.lang.TempDir

import static com.github.tomakehurst.wiremock.client.WireMock.*

class DrsPublishObserverTest extends Specification {

    static final String REGISTER = '/ga4gh/drs/v1/objects/register'

    @TempDir Path dir

    WireMockServer server = new WireMockServer(WireMockConfiguration.options().dynamicPort())
    Session session

    def setup() {
        server.start()
        server.stubFor(post(REGISTER).willReturn(jsonResponse('{"objects": [{"id": "abc-123"}]}', 201)))
    }

    def cleanup() {
        server.stop()
        Global.session = null
    }

    /** As the factory makes it, from the config */
    def observer(Map publish = [:]) {
        final host = "localhost:${server.port()}".toString()
        final config = [drs: [metadataScheme: 'http', hosts: [(host): [accessToken: 'secret']], publish: [server: host] + publish]]
        session = Mock(Session) { getConfig() >> config }
        Global.session = session
        return new DrsPublishObserverFactory().create(session).first()
    }

    Path file(String name, String text) {
        final path = dir.resolve(name)
        Files.createDirectories(path.parent)
        path.text = text
        return path
    }

    List<Map> sent() {
        return server.findAll(postRequestedFor(urlEqualTo(REGISTER))).collect { new JsonSlurper().parseText(it.bodyAsString).candidates[0] as Map }
    }

    def 'should only observe the run when there is a server to register files with'() {
        given:
        session = Mock(Session) { getConfig() >> CONFIG }

        expect:
        new DrsPublishObserverFactory().create(session).size() == COUNT

        where:
        CONFIG                                      | COUNT
        [:]                                         | 0
        [drs: [accessToken: 'x']]                   | 0
        [drs: [publish: [index: 'a.tsv']]]          | 0
        [drs: [publish: [server: 'example.org']]]   | 1
    }

    def 'should register a published file with the credentials of its server'() {
        given:
        final target = file('reads.txt', 'hello\n')
        final observer = observer(fields: [description: 'a test'])

        when:
        observer.onFilePublish(new FilePublishEvent(null, target, null))

        then:
        0 * session.abort(_)
        server.verify(1, postRequestedFor(urlEqualTo(REGISTER)).withHeader('Authorization', equalTo('Bearer secret')))
        sent() == [[
            name          : 'reads.txt',
            size          : 6,
            checksums     : [[type: 'sha-256', checksum: '5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03']],
            access_methods: [[type: 'file', access_url: [url: "file://$target".toString()]]],
            description   : 'a test',
        ]]
    }

    def 'should register the files of a published directory, and only those to include'() {
        given:
        file('out/a.bam', 'a'); file('out/sub/b.bam', 'b'); file('out/sub/b.log', 'b')

        when:
        observer(include: INCLUDE).onFilePublish(new FilePublishEvent(null, dir.resolve('out'), null))

        then:
        sent()*.name.toSorted() == NAMES

        where:
        INCLUDE            | NAMES
        null               | ['a.bam', 'b.bam', 'b.log']
        '*.bam'            | ['a.bam', 'b.bam']
        ['a.*', '*.log']   | ['a.bam', 'b.log']
    }

    def 'should fail the run when a file cannot be registered, unless told not to'() {
        given:
        server.stubFor(post(REGISTER).willReturn(unauthorized()))
        final observer = observer(OPTIONS)

        when:
        observer.onFilePublish(new FilePublishEvent(null, file('a.txt', 'a'), null))

        then:
        ABORTS * session.abort({ it.message.contains('a.txt') && it.message.contains('HTTP 401') })

        where:
        OPTIONS                 | ABORTS
        [:]                     | 1
        [failOnError: false]    | 0
    }

    def 'should write the index at the end of the run'() {
        given:
        final target = file('a.txt', 'a')
        final index = dir.resolve('new/drs.tsv')
        final observer = observer(index: index.toString())

        when:
        observer.onFilePublish(new FilePublishEvent(null, target, null))
        observer.onFlowComplete()

        then:
        index.text == "drs_uri\tfile\ndrs://localhost:${server.port()}/abc-123\t$target\n"
    }

    def 'should reject a URL as the server'() {
        when:
        new DrsPublishObserver(Mock(Session), new DrsPublishConfig(server: 'https://drs.example.org'))

        then:
        final e = thrown(IllegalArgumentException)
        e.message.contains('drs.publish.server')
    }
}
