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

import nextflow.Session
import nextflow.ga4gh.tes.client.api.TaskServiceApi
import nextflow.ga4gh.tes.client.model.TesCreateTaskResponse
import nextflow.ga4gh.tes.client.model.TesExecutorLog
import nextflow.ga4gh.tes.client.model.TesFileType
import nextflow.ga4gh.tes.client.model.TesState
import nextflow.ga4gh.tes.client.model.TesTask
import nextflow.ga4gh.tes.client.model.TesTaskLog
import nextflow.processor.TaskStatus

import java.nio.file.Path
import java.nio.file.Paths

import nextflow.processor.TaskConfig
import nextflow.processor.TaskProcessor
import nextflow.processor.TaskRun
import spock.lang.Specification
/**
 * @author Emilio Palumbo <emilio.palumbo@crg.eu>
 */
class TesTaskHandlerTest extends Specification {

    def 'should normalize canonical and legacy az urls to storage-account az format'() {

        given:
        def executor = Mock(TesExecutor)
        def task = Mock(TaskRun) {
            getWorkDir() >> Paths.get('.')
        }
        def handler = new TesTaskHandler(task, executor)
        def method = TesTaskHandler.getDeclaredMethod('fixTesAzureLocalPath', String)
        method.accessible = true

        when:
        def canonical = method.invoke(handler, 'az://mystorage/inputs/work/file.txt')
        def legacy = method.invoke(handler, 'az://inputs/work/file.txt')

        then:
        canonical == 'az://mystorage/inputs/work/file.txt'
        legacy == 'az://mystorage/inputs/work/file.txt'
        2 * executor.getAzureStorageAccount() >> 'mystorage'
    }

    def 'should set resources' () {

        given:
        def executor = Mock(TesExecutor)
        def task = Mock(TaskRun) {
            getInputFilesMap() >> [:]
            getOutputFilesNames() >> []
            getOutputsByType(_) >> [:]
        }
        task.getName() >> 'tes-task'
        task.getWorkDir() >> Paths.get(".")
        task.getConfig() >> new TaskConfig(memory: '2GB', cpus: 4, disk: '10GB')
        task.getContainer() >> 'foo'
        def handler = new TesTaskHandler(task, executor)


        when:
        def t = handler.newTesTask()

        then:
        t.getResources().cpuCores == 4
        t.getResources().ramGb == 2
        t.getResources().diskGb == 10
        t.getResources().preemptible == null
        t.getResources().zones == null

    }

    def 'should apply tags to TES task'() {
        given:
        def executor = Mock(TesExecutor)
        def task = Mock(TaskRun) {
            getInputFilesMap() >> [:]
            getOutputFilesNames() >> []
            getOutputsByType(_) >> [:]
        }
        task.getName() >> 'tes-task'
        task.getWorkDir() >> Paths.get('.')
        task.getConfig() >> new TaskConfig()
        task.getContainer() >> 'foo'
        def handler = new TesTaskHandler(task, executor)

        when:
        def t = handler.newTesTask()

        then:
        1 * executor.getTags() >> [env: 'prod', team: 'bio']
        t.getTags() == [env: 'prod', team: 'bio']
    }

    def 'should merge resource labels into TES tags'() {
        given:
        def executor = Mock(TesExecutor)
        def task = Mock(TaskRun) {
            getInputFilesMap() >> [:]
            getOutputFilesNames() >> []
            getOutputsByType(_) >> [:]
        }
        task.getName() >> 'tes-task'
        task.getWorkDir() >> Paths.get('.')
        task.getConfig() >> new TaskConfig(resourceLabels: [team: 'genomics', project: 'p1', cost: 42])
        task.getContainer() >> 'foo'
        def handler = new TesTaskHandler(task, executor)

        when:
        def t = handler.newTesTask()

        then:
        1 * executor.getTags() >> [env: 'prod', team: 'bio']
        // process-level resourceLabels override global tes.tags
        t.getTags() == [env: 'prod', team: 'genomics', project: 'p1', cost: '42']
    }

    def 'should not set tags when none are configured'() {
        given:
        def executor = Mock(TesExecutor)
        def task = Mock(TaskRun) {
            getInputFilesMap() >> [:]
            getOutputFilesNames() >> []
            getOutputsByType(_) >> [:]
        }
        task.getName() >> 'tes-task'
        task.getWorkDir() >> Paths.get('.')
        task.getConfig() >> new TaskConfig()
        task.getContainer() >> 'foo'
        def handler = new TesTaskHandler(task, executor)

        when:
        def t = handler.newTesTask()

        then:
        1 * executor.getTags() >> null
        t.getTags() == null
    }

    def 'should use the last task log and last executor log for the exit status'() {
        given:
        def client = Mock(TaskServiceApi)
        def executor = Mock(TesExecutor) { getClient() >> client }
        def task = Mock(TaskRun) {
            getName() >> 'foo'
            getWorkDir() >> Paths.get('.')
        }
        def handler = new TesTaskHandler(task, executor)
        handler.@requestId = 'tes-123'

        // first attempt failed with a system error, the retry failed in the executor
        def attempt1 = new TesTaskLog().logs([new TesExecutorLog().exitCode(99)])
        def attempt2 = new TesTaskLog().logs([new TesExecutorLog().exitCode(0), new TesExecutorLog().exitCode(3)])
        def tesTask = new TesTask().state(TesState.EXECUTOR_ERROR)
        tesTask.@logs = [attempt1, attempt2]   // `logs` is read-only in the generated client

        when:
        def status = handler.readExitStatus()

        then:
        1 * client.getTask('tes-123', 'FULL') >> tesTask
        status == 3
    }

    def 'should default exit status to 1 when executor error has no executor logs'() {
        given:
        def client = Mock(TaskServiceApi)
        def executor = Mock(TesExecutor) { getClient() >> client }
        def task = Mock(TaskRun) {
            getName() >> 'foo'
            getWorkDir() >> Paths.get('.')
        }
        def handler = new TesTaskHandler(task, executor)
        handler.@requestId = 'tes-123'

        def tesTask = new TesTask().state(TesState.EXECUTOR_ERROR)
        tesTask.@logs = [new TesTaskLog()]

        when:
        def status = handler.readExitStatus()

        then:
        1 * client.getTask('tes-123', 'FULL') >> tesTask
        status == 1
    }

    def 'should expose TES task id as trace native_id'() {
        given:
        def task = Mock(TaskRun) {
            getWorkDir() >> Paths.get('.')
            getConfig() >> new TaskConfig()
            getProcessor() >> Mock(TaskProcessor) {
                getName() >> 'proc'
                getExecutor() >> Mock(TesExecutor) { getName() >> 'tes' }
            }
        }
        def handler = new TesTaskHandler(task, Mock(TesExecutor))
        handler.@requestId = 'tes-abc'

        when:
        def trace = handler.getTraceRecord()

        then:
        trace.get('native_id') == 'tes-abc'
    }

    def 'should declare the control files read back by Nextflow as outputs'() {
        given:
        def executor = Mock(TesExecutor)
        def task = Mock(TaskRun) {
            getInputFilesMap() >> [:]
            getOutputsByType(_) >> [:]
            getOutputEnvNames() >> ENVS
            getOutputEvals() >> EVALS
            getProcessor() >> Mock(TaskProcessor) {
                getSession() >> Mock(Session) { getStatsEnabled() >> STATS }
            }
        }
        task.getName() >> 'tes-task'
        task.getWorkDir() >> Paths.get('/some/dir')
        task.getConfig() >> new TaskConfig()
        task.getContainer() >> 'foo'
        def handler = new TesTaskHandler(task, executor)

        when:
        def outputs = handler.newTesTask().getOutputs()

        then:
        outputs*.path == ['.command.out', '.command.err', '.command.log', '.exitcode', *EXPECTED].collect { "/work/$it".toString() }
        outputs*.url == ['.command.out', '.command.err', '.command.log', '.exitcode', *EXPECTED].collect { "/some/dir/$it".toString() }
        outputs.every { it.type == TesFileType.FILE }

        where:
        ENVS    | EVALS                 | STATS | EXPECTED
        []      | [:]                   | false | []
        ['FOO'] | [:]                   | false | ['.command.env']
        []      | [nxf_out_eval_1: 'x'] | false | ['.command.env']
        []      | [:]                   | true  | ['.command.trace']
        ['FOO'] | [:]                   | true  | ['.command.env', '.command.trace']
    }

    def 'should create the env and trace files upfront only when they are declared as outputs'() {
        given:
        def task = Mock(TaskRun) {
            getWorkDir() >> Paths.get('/some/dir')
            getConfig() >> new TaskConfig()
            getProcessor() >> Mock(TaskProcessor) {
                getSession() >> Mock(Session) { getStatsEnabled() >> STATS }
                getExecutor() >> Mock(TesExecutor)
            }
            getOutputEnvNames() >> ENVS
            getOutputEvals() >> EVALS
        }
        def handler = new TesTaskHandler(task, Mock(TesExecutor))

        expect:
        handler.newTesBashBuilder(task, null).headerScript == EXPECTED

        where:
        ENVS    | EVALS                 | STATS | EXPECTED
        []      | [:]                   | false | 'NXF_CHDIR=/work'
        ['FOO'] | [:]                   | false | 'NXF_CHDIR=/work\ntouch /work/.command.env'
        []      | [nxf_out_eval_1: 'x'] | false | 'NXF_CHDIR=/work\ntouch /work/.command.env'
        []      | [:]                   | true  | 'NXF_CHDIR=/work\ntouch /work/.command.trace'
        ['FOO'] | [:]                   | true  | 'NXF_CHDIR=/work\ntouch /work/.command.env\ntouch /work/.command.trace'
    }

    def 'should submit job' () {

        given:
        def executor = Mock(TesExecutor)
        def task = Mock(TaskRun)
        def bashBuilder = Mock(TesBashBuilder)
        def client = Mock(TaskServiceApi)
        def handler = Spy(TesTaskHandler)
        handler.@client = client
        handler.@executor = executor
        handler.task = task

        def req = Mock(TesTask)
        def resp = Mock(TesCreateTaskResponse)

        when:
        handler.submit()
        then:
        1 * executor.getRemoteBinDir() >> Path.of("/work/bin")
        1 * handler.newTesBashBuilder(task, "/work/bin") >> bashBuilder
        1 * bashBuilder.build() >> null
        1 * handler.newTesTask() >> req
        1 * client.createTask(req) >> resp
        1 * resp.getId() >> '12345'

        handler.status == TaskStatus.SUBMITTED
        handler.requestId == '12345'
    }

}
