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

import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder
import com.github.tomakehurst.wiremock.core.WireMockConfiguration
import com.github.tomakehurst.wiremock.http.Fault
import com.squareup.okhttp.ConnectionPool
import nextflow.Session
import nextflow.ga4gh.tes.client.ApiClient
import nextflow.ga4gh.tes.client.ApiException
import nextflow.ga4gh.tes.client.api.TaskServiceApi
import nextflow.ga4gh.tes.client.model.TesTask
import nextflow.processor.TaskRun
import nextflow.processor.TaskStatus
import nextflow.util.Duration
import spock.lang.Shared
import spock.lang.Specification

import java.nio.file.Paths

import static com.github.tomakehurst.wiremock.client.WireMock.*

/**
 * Tests how {@link TesTaskHandler} copes with errors of the TES server, using a
 * real embedded HTTP server (WireMock). Each call to a `checkIf` method stands
 * for a poll of Nextflow's task monitor.
 */
class TesTaskHandlerRetryTest extends Specification {

    @Shared
    WireMockServer wireMock

    TesExecutor executor

    def setupSpec() {
        wireMock = new WireMockServer(WireMockConfiguration.options().dynamicPort())
        wireMock.start()
    }

    def cleanupSpec() {
        wireMock?.stop()
    }

    def setup() {
        wireMock.resetAll()
        executor = new TesExecutor(session: new Session([:]))
        executor.@client = new TaskServiceApi(new ApiClient(basePath: "http://127.0.0.1:${wireMock.port()}"))
        // OkHttp itself sends a request again when a connection that it reuses fails
        executor.client.apiClient.httpClient.connectionPool = new ConnectionPool(0, 1)
    }

    def handler(TaskStatus status, String id = 't1') {
        def task = Spy(TaskRun)
        task.getName() >> 'foo'
        task.workDir = Paths.get('/some/dir')
        def result = new TesTaskHandler(task, executor)
        result.@requestId = id
        result.status = status
        return result
    }

    static ResponseDefinitionBuilder tesTask(String state) {
        okJson("""{"id":"t1","state":"$state"}""")
    }

    /** Stubs the responses to the requests for a task, in order; the last one repeats */
    void stubTask(List<ResponseDefinitionBuilder> responses, String view = null) {
        responses.eachWithIndex { response, i ->
            def request = get(urlPathEqualTo('/v1/tasks/t1'))
                .withQueryParam('view', view ? equalTo(view) : absent())
                .inScenario("view $view")
                .whenScenarioStateIs(i ? "$i".toString() : 'Started')
            if( i < responses.size() - 1 )
                request.willSetStateTo("${i + 1}".toString())
            wireMock.stubFor(request.willReturn(response))
        }
    }

    int requests(String path = '/v1/tasks/.*') {
        wireMock.findAll(getRequestedFor(urlPathMatching(path))).size()
    }

    def 'should poll again after a transient error'() {
        given:
        def error = ERROR instanceof Fault ? aResponse().withFault(ERROR) : aResponse().withStatus(ERROR)
        stubTask([error, tesTask('RUNNING')])
        def handler = handler(TaskStatus.SUBMITTED)

        expect:
        !handler.checkIfRunning()
        handler.status == TaskStatus.SUBMITTED
        handler.checkIfRunning()
        handler.status == TaskStatus.RUNNING
        requests() == 2

        where:
        ERROR << [429, 500, 502, 503, 504, Fault.EMPTY_RESPONSE, Fault.CONNECTION_RESET_BY_PEER]
    }

    def 'should complete a task after transient errors'() {
        given:
        stubTask([serviceUnavailable(), tesTask('COMPLETE')])
        stubTask([serviceUnavailable(), tesTask('COMPLETE')], 'FULL')
        def handler = handler(TaskStatus.RUNNING)

        expect: 'the first error is for the state, the second for the exit status'
        !handler.checkIfCompleted()
        !handler.checkIfCompleted()
        handler.status == TaskStatus.RUNNING
        handler.checkIfCompleted()
        handler.status == TaskStatus.COMPLETED
        handler.task.exitStatus == 0
    }

    def 'should give up when the server does not recover'() {
        given:
        stubTask([serviceUnavailable()])
        def handler = handler(TaskStatus.RUNNING)

        expect:
        !handler.checkIfCompleted()

        when: 'it has failed for too long'
        handler.@maxPollFailure = Duration.of(0)
        handler.checkIfCompleted()

        then:
        def e = thrown(ApiException)
        e.code == 503
        requests() == 2
    }

    def 'should give up reading the exit status when the server does not recover'() {
        given:
        stubTask([tesTask('EXECUTOR_ERROR')])
        stubTask([serviceUnavailable()], 'FULL')
        def handler = handler(TaskStatus.RUNNING)

        expect:
        !handler.checkIfCompleted()

        when: 'only the requests for the exit status have failed for too long'
        handler.@failingSince.put('FULL', System.nanoTime() - Duration.of('6m').toMillis() * 1_000_000)
        def completed = handler.checkIfCompleted()

        then:
        completed
        handler.task.exitStatus == Integer.MAX_VALUE
    }

    def 'should not poll again after a permanent error'() {
        given:
        stubTask([aResponse().withStatus(STATUS)])
        def handler = handler(TaskStatus.SUBMITTED)

        when:
        handler.checkIfRunning()

        then:
        def e = thrown(ApiException)
        e.code == STATUS
        requests() == 1

        where:
        STATUS << [400, 401, 403, 404, 501]
    }

    def 'should pause the polling of all tasks during an outage'() {
        given:
        wireMock.stubFor(get(anyUrl()).willReturn(serviceUnavailable()))
        def handlers = (1..20).collect { handler(TaskStatus.SUBMITTED, "t$it") }

        when: 'two polls of all tasks'
        2.times { handlers.each { assert !it.checkIfRunning() } }
        then:
        requests() == 3

        when: 'the pause is over, but the server is still down'
        executor.pollBreaker.halfOpen()
        handlers.each { assert !it.checkIfRunning() }
        then:
        requests() == 4

        when: 'the pause is over, and the server is back'
        wireMock.stubFor(get(anyUrl()).willReturn(tesTask('RUNNING')))
        executor.pollBreaker.halfOpen()
        then:
        handlers.every { it.checkIfRunning() }
        requests() == 24
    }

    def 'should keep polling the other tasks when one fails'() {
        given:
        wireMock.stubFor(get(anyUrl()).willReturn(tesTask('QUEUED')))
        wireMock.stubFor(get(urlPathEqualTo('/v1/tasks/t1')).willReturn(serverError()))
        def handlers = (1..3).collect { handler(TaskStatus.SUBMITTED, "t$it") }

        when:
        5.times { handlers.each { it.checkIfRunning() } }

        then:
        requests('/v1/tasks/t1') == 5
        requests('/v1/tasks/t3') == 5
    }

    def 'should submit a task only once'() {
        given:
        wireMock.stubFor(post('/v1/tasks').willReturn(serviceUnavailable()))
        def handler = Spy(TesTaskHandler, constructorArgs: [handler(TaskStatus.NEW).task, executor])
        handler.newTesBashBuilder(_, _) >> Mock(TesBashBuilder)
        handler.newTesTask() >> new TesTask(name: 'foo')

        when:
        handler.submit()

        then:
        thrown(ApiException)
        wireMock.findAll(postRequestedFor(urlEqualTo('/v1/tasks'))).size() == 1
    }
}
