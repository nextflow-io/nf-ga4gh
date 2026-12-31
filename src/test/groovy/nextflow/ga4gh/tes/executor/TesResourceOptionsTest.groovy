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

import java.nio.file.Path

import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.core.WireMockConfiguration
import groovy.json.JsonSlurper
import nextflow.Session
import nextflow.ga4gh.tes.client.ApiClient
import nextflow.ga4gh.tes.client.api.TaskServiceApi
import nextflow.processor.TaskConfig
import nextflow.processor.TaskRun
import spock.lang.AutoCleanup
import spock.lang.Shared
import spock.lang.Specification
import spock.lang.Unroll

import static com.github.tomakehurst.wiremock.client.WireMock.*

/**
 * Tests the TES resource options, both run-wide ({@code tes.*}) and of a
 * process ({@code ext.tes*}), in the request model and in the JSON sent.
 */
class TesResourceOptionsTest extends Specification {

    static final Map ALL_TES = [preemptible: true, zones: ['a', 'b'], backendParameters: [vm_size: 'x'], backendParametersStrict: true]
    static final Map ALL_EXT = [tesPreemptible: true, tesZones: ['a', 'b'], tesBackendParameters: [vm_size: 'x'], tesBackendParametersStrict: true]
    static final Map ALL_SENT = [preemptible: true, zones: ['a', 'b'], backend_parameters: [vm_size: 'x'], backend_parameters_strict: true]

    @Shared
    @AutoCleanup('stop')
    WireMockServer wireMock = new WireMockServer(WireMockConfiguration.options().dynamicPort())

    def setupSpec() {
        wireMock.start()
    }

    def cleanup() {
        wireMock.resetAll()
    }

    private TesTaskHandler newHandler(Map tes, Map ext, Map context = [:]) {
        final executor = new TesExecutor(session: new Session([tes: tes]))
        executor.@client = new TaskServiceApi(new ApiClient().setBasePath("http://localhost:${wireMock.port()}"))
        final config = new TaskConfig(ext ? [cpus: 2, ext: ext] : [cpus: 2])
        config.setContext(context)
        final task = Mock(TaskRun) {
            getInputFilesMap() >> [:]
            getOutputsByType(_) >> [:]
            getName() >> 'tes-task'
            getWorkDir() >> Path.of('/work/ab/cdef')
            getContainer() >> 'ubuntu'
            getConfig() >> config
        }
        return new TesTaskHandler(task, executor)
    }

    /** Send the task to the mock server, and return the request body */
    private String sentBody(TesTaskHandler handler) {
        wireMock.stubFor(post(anyUrl()).willReturn(okJson('{"id":"1"}')))
        handler.client.createTask(handler.newTesTask())
        final requests = wireMock.findAll(postRequestedFor(anyUrl()))
        assert requests.size() == 1
        return requests[0].bodyAsString
    }

    @Unroll
    def 'should send the resource options: #CASE'() {
        when:
        def resources = new JsonSlurper().parseText(sentBody(newHandler(TES, EXT))).resources

        then:
        resources == [cpu_cores: 2, backend_parameters_strict: false] + EXPECTED

        where:
        CASE               | TES                                                | EXT                                                        | EXPECTED
        'global only'      | ALL_TES                                            | [:]                                                        | ALL_SENT
        'process only'     | [:]                                                | ALL_EXT                                                    | ALL_SENT
        'other option'     | [preemptible: true]                                | [tesZones: ['a']]                                          | [preemptible: true, zones: ['a']]
        'process false'    | [preemptible: true, backendParametersStrict: true] | [tesPreemptible: false, tesBackendParametersStrict: false] | [preemptible: false]
        'process zones'    | [zones: ['a', 'b']]                                | [tesZones: ['c']]                                          | [zones: ['c']]
        'no process zones' | [zones: ['a', 'b']]                                | [tesZones: []]                                             | [:]
        'merged keys'      | [backendParameters: [a: '1', b: '2']]              | [tesBackendParameters: [b: '3', c: '4']]                   | [backend_parameters: [a: '1', b: '3', c: '4']]
        'case of keys'     | [backendParameters: [vm_size: 'x']]                | [tesBackendParameters: [VM_SIZE: 'y']]                     | [backend_parameters: [VM_SIZE: 'y']]
        'removed key'      | [backendParameters: [a: '1', b: '2']]              | [tesBackendParameters: [b: null]]                          | [backend_parameters: [a: '1']]
        'empty map'        | [backendParameters: [:]]                           | [tesBackendParameters: [:]]                                | [:]
    }

    def 'should send the same request as before without resource options'() {
        when:
        def body = sentBody(newHandler([:], [args: '--foo']))

        then:
        body.contains('"resources":{"cpu_cores":2,"backend_parameters_strict":false}')
    }

    def 'should convert the values of resource options'() {
        given:
        def name = 'east'

        when:
        def res = newHandler(
            [preemptible: 'false', zones: "us-$name", backendParameters: [count: 2, drivers: true, "k_$name": "v-$name"]],
            [tesBackendParametersStrict: 'true', tesBackendParameters: [ratio: 0.5]]).newTesTask().resources

        then:
        res.preemptible == false
        res.backendParametersStrict == true
        res.zones == ['us-east']
        res.zones.every { it instanceof String }
        res.backendParameters == [count: '2', drivers: 'true', k_east: 'v-east', ratio: '0.5']
        res.backendParameters.every { k, v -> k instanceof String && v instanceof String }
    }

    @Unroll
    def 'should evaluate the dynamic options of a process on attempt #ATTEMPT'() {
        given:
        def ext = [
            tesPreemptible: { attempt == 1 },
            tesBackendParameters: [gpu_count: { attempt * 2 }, vm_size: "size-${-> attempt}"] ]

        when:
        def res = newHandler([:], ext, [attempt: ATTEMPT]).newTesTask().resources

        then:
        res.preemptible == PREEMPTIBLE
        res.backendParameters == [gpu_count: GPUS, vm_size: SIZE]

        where:
        ATTEMPT | PREEMPTIBLE | GPUS | SIZE
        1       | true        | '2'  | 'size-1'
        2       | false       | '4'  | 'size-2'
    }
}
