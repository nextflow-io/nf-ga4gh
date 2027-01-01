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

package nextflow.ga4gh.tes.executor

import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.core.WireMockConfiguration
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import nextflow.Session
import nextflow.ga4gh.tes.client.ApiClient
import nextflow.ga4gh.tes.client.api.TaskServiceApi
import nextflow.ga4gh.tes.client.auth.ApiKeyAuth
import nextflow.ga4gh.tes.client.auth.HttpBasicAuth
import nextflow.ga4gh.tes.client.auth.OAuth
import nextflow.ga4gh.tes.client.model.TesTask
import org.slf4j.LoggerFactory
import spock.lang.Specification

import static com.github.tomakehurst.wiremock.client.WireMock.*

/**
 *
 * @author Paolo Di Tommaso <paolo.ditommaso@gmail.com>
 */
class TesExecutorTest extends Specification {

    def 'should get endpoint' () {
        given:
        def config = [
            tes: [endpoint: 'http://foo.com']
        ]
        def session = new Session(config)
        def exec = new TesExecutor(session: session)

        when:
        def result = exec.getEndpoint()
        then:
        result == 'http://foo.com'
    }

    def 'should strip trailing slashes from the endpoint' () {
        given:
        def exec = new TesExecutor(session: new Session(CONFIG))

        expect:
        exec.getEndpoint() == EXPECTED

        where:
        CONFIG                                              | EXPECTED
        [:]                                                 | 'http://localhost:8000'
        [tes: [endpoint: 'http://foo.com']]                 | 'http://foo.com'
        [tes: [endpoint: 'http://foo.com/']]                | 'http://foo.com'
        [tes: [endpoint: 'http://foo.com:8000///']]         | 'http://foo.com:8000'
        [tes: [endpoint: 'http://foo.com/ga4gh/tes']]       | 'http://foo.com/ga4gh/tes'
        [tes: [endpoint: 'http://foo.com/ga4gh/tes/']]      | 'http://foo.com/ga4gh/tes'
        [tes: [endpoint: 'http://foo.com/ga4gh/tes//']]     | 'http://foo.com/ga4gh/tes'
        [tes: [endpoint: "http://${'foo.com'}/"]]           | 'http://foo.com'
    }

    def 'should send requests without a double slash' () {
        given:
        def wireMock = new WireMockServer(WireMockConfiguration.options().dynamicPort())
        wireMock.start()
        wireMock.stubFor(any(anyUrl()).willReturn(okJson('{"id": "task-1"}')))
        def endpoint = "http://localhost:${wireMock.port()}${PATH}"
        def exec = new TesExecutor(session: new Session([tes: [endpoint: endpoint]]), name: 'tes')

        when:
        exec.register()
        exec.getClient().createTask(new TesTask())

        then:
        wireMock.findAll(postRequestedFor(anyUrl()))*.url == [EXPECTED]

        cleanup:
        wireMock?.stop()

        where:
        PATH            | EXPECTED
        ''              | '/v1/tasks'
        '/'             | '/v1/tasks'
        '//'            | '/v1/tasks'
        '/ga4gh/tes/'   | '/ga4gh/tes/v1/tasks'
    }

    def 'should get the display name without logging' () {
        // Nextflow's ANSI progress display calls getDisplayName() while it holds
        // its own lock; logging there can deadlock with a thread that logs at INFO.
        given:
        def logger = LoggerFactory.getLogger(TesExecutor) as Logger
        def events = new ListAppender<ILoggingEvent>()
        events.start()
        logger.addAppender(events)
        def exec = new TesExecutor(session: new Session([tes: [endpoint: 'http://foo.com']]), name: 'tes')

        when:
        def result = exec.getDisplayName()

        then:
        result == 'tes [http://foo.com]'
        events.list.isEmpty()

        cleanup:
        logger.detachAppender(events)
    }

     def 'should resolve endpoint from config when env not set'() {
        given:
        def config = [tes: [endpoint: 'http://example.com']]
        def session = new Session(config)
        def exec = new TesExecutor(session: session)

        when:
        def result = exec.getEndpoint()

        then:
        result == System.getenv('NXF_EXECUTOR_TES_ENDPOINT') ?: 'http://example.com'
    }

    def 'should configure basic auth'() {
        given:
        def config = [tes: [basicUsername: 'user1', basicPassword: 'pass1']]
        def exec = new TesExecutor(session: new Session(config))

        when:
        def auths = exec.getAuthentications()

        then:
        auths.size() == 1
        auths['basic'] instanceof HttpBasicAuth
        (auths['basic'] as HttpBasicAuth).username == 'user1'
        (auths['basic'] as HttpBasicAuth).password == 'pass1'
    }

    def 'should configure api key auth in query mode'() {
        given:
        def config = [tes: [apiKeyParamName: 'key', apiKey: 'secret123']]
        def exec = new TesExecutor(session: new Session(config))

        when:
        def auths = exec.getAuthentications()

        then:
        auths.size() == 1
        auths['apikey'] instanceof ApiKeyAuth
        (auths['apikey'] as ApiKeyAuth).apiKey == 'secret123'
        (auths['apikey'] as ApiKeyAuth).location == 'query'
        (auths['apikey'] as ApiKeyAuth).paramName == 'key'
    }

    def 'should configure api key auth in header mode'() {
        given:
        def config = [tes: [apiKeyParamName: 'X-Api-Key', apiKey: 'secret123', apiKeyParamMode: 'header']]
        def exec = new TesExecutor(session: new Session(config))

        when:
        def auths = exec.getAuthentications()

        then:
        auths.size() == 1
        auths['apikey'] instanceof ApiKeyAuth
        (auths['apikey'] as ApiKeyAuth).location == 'header'
    }

    def 'should configure oauth'() {
        given:
        def config = [tes: [oauthToken: 'mytoken']]
        def exec = new TesExecutor(session: new Session(config))

        when:
        def auths = exec.getAuthentications()

        then:
        auths.size() == 1
        auths['oauth'] instanceof OAuth
        (auths['oauth'] as OAuth).accessToken == 'mytoken'
    }

    def 'should return no auths when none configured'() {
        given:
        def exec = new TesExecutor(session: new Session([:]))

        when:
        def auths = exec.getAuthentications()

        then:
        auths.isEmpty()
    }

    def 'should configure tags'() {
        given:
        def config = [tes: [tags: [env: 'prod', team: 'bio']]]
        def exec = new TesExecutor(session: new Session(config))

        when:
        def tags = exec.getTags()

        then:
        tags == [env: 'prod', team: 'bio']
        tags.every { k, v -> v instanceof String }
    }

    def 'should stringify GString tag values'() {
        given:
        def myVar = 'dynamic'
        def config = [tes: [tags: [label: "${myVar}-value"]]]
        def exec = new TesExecutor(session: new Session(config))

        when:
        def tags = exec.getTags()

        then:
        tags['label'] == 'dynamic-value'
        tags['label'] instanceof String
    }

    def 'should return null tags when not configured'() {
        given:
        def exec = new TesExecutor(session: new Session([:]))

        when:
        def tags = exec.getTags()

        then:
        tags == null
    }

    def 'should read poll interval from config'() {
        given:
        def config = [tes: [pollInterval: '30s']]
        def session = new Session(config)

        expect:
        session.config.navigate('tes.pollInterval', '5s') == '30s'
    }

    def 'should use default poll interval when not configured'() {
        given:
        def session = new Session([:])

        expect:
        session.config.navigate('tes.pollInterval', '5s') == '5s'
    }

    def 'should warm up the client in the background'() {
        given:
        def requests = []
        def server = HttpServer.create(new InetSocketAddress('127.0.0.1', 0), 0)
        server.createContext('/') { HttpExchange ex ->
            requests << "${ex.requestMethod} ${ex.requestURI}".toString()
            def body = '{"id":"tes"}'.bytes
            ex.sendResponseHeaders(200, body.length)
            ex.responseBody.withStream { it.write(body) }
        }
        server.start()
        def exec = new TesExecutor(session: new Session([:]))
        exec.@client = new TaskServiceApi(new ApiClient(basePath: "http://127.0.0.1:${server.address.port}"))

        when:
        def thread = exec.warmUpClient()
        thread.join(10_000)

        then:
        thread.daemon
        !thread.alive
        requests == ['GET /service-info']

        cleanup:
        server?.stop(0)
    }

    def 'should ignore a failed warm-up'() {
        given:
        // a port with nothing listening
        def port = new ServerSocket(0).withCloseable { it.localPort }
        def exec = new TesExecutor(session: new Session([:]))
        exec.@client = new TaskServiceApi(new ApiClient(basePath: "http://127.0.0.1:${port}"))

        when:
        def thread = exec.warmUpClient()
        thread.join(10_000)

        then:
        !thread.alive
        noExceptionThrown()
    }
}
