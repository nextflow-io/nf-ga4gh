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

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.core.read.ListAppender
import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.core.WireMockConfiguration
import nextflow.Session
import nextflow.exception.NodeTerminationException
import nextflow.ga4gh.tes.client.ApiClient
import nextflow.ga4gh.tes.client.api.TaskServiceApi
import nextflow.ga4gh.tes.client.model.TesCreateTaskResponse
import nextflow.ga4gh.tes.client.model.TesExecutorLog
import nextflow.ga4gh.tes.client.model.TesFileType
import nextflow.ga4gh.tes.client.model.TesState
import nextflow.ga4gh.tes.client.model.TesTask
import nextflow.ga4gh.tes.client.model.TesTaskLog
import nextflow.processor.ErrorStrategy
import nextflow.processor.TaskStatus

import java.nio.file.Path
import java.nio.file.Paths
import java.util.concurrent.ExecutorService

import nextflow.processor.TaskConfig
import nextflow.processor.TaskContext
import nextflow.processor.TaskProcessor
import nextflow.processor.TaskRun
import nextflow.script.params.FileOutParam
import org.slf4j.LoggerFactory
import spock.lang.Specification

import static com.github.tomakehurst.wiremock.client.WireMock.*
/**
 * @author Emilio Palumbo <emilio.palumbo@crg.eu>
 */
class TesTaskHandlerTest extends Specification {

    def 'should declare output globs as TES wildcards'() {
        given:
        def executor = Mock(TesExecutor)
        def param = new FileOutParam(new Binding(), [])
        param.bind(PATTERN)
        param.glob = GLOB
        param.type = 'file'
        def task = Mock(TaskRun) {
            getInputFilesMap() >> [:]
            getOutputsByType(_) >> [(param): null]
        }
        task.getName() >> 'tes-task'
        task.getWorkDir() >> Paths.get('/some/dir')
        task.getConfig() >> new TaskConfig()
        task.getContainer() >> 'foo'
        def handler = new TesTaskHandler(task, executor)

        when:
        def outputs = handler.newTesTask().getOutputs().findAll { !it.path.startsWith('/work/.') }

        then:
        outputs*.path == PATHS
        outputs*.pathPrefix == PREFIXES
        outputs*.url == URLS

        where:
        PATTERN        | GLOB  | PATHS                          | PREFIXES           | URLS
        'a.txt'        | true  | ['/work/a.txt']                | [null]             | ['file:///some/dir/a.txt']
        '*.txt'        | true  | ['/work/*.txt']                | ['/work']          | ['file:///some/dir']
        '[ab].txt'     | true  | ['/work/[ab].txt']             | ['/work']          | ['file:///some/dir']
        '[!ab].txt'    | true  | ['/work/[!ab].txt']            | ['/work']          | ['file:///some/dir']
        '*.{bam,bai}'  | true  | ['/work/*.bam', '/work/*.bai'] | ['/work', '/work'] | ['file:///some/dir', 'file:///some/dir']
        '{a*,*b}'      | true  | ['/work/a*', '/work/*b']       | ['/work', '/work'] | ['file:///some/dir', 'file:///some/dir']
        '{x,y}.txt'    | true  | ['/work/x.tx[*t]', '/work/y.tx[*t]'] | ['/work', '/work'] | ['file:///some/dir', 'file:///some/dir']
        '{x,y*}.txt'   | true  | ['/work/x.tx[*t]', '/work/y*.txt'] | ['/work', '/work'] | ['file:///some/dir', 'file:///some/dir']
        '**.txt'       | true  | ['/work/**.txt']               | ['/work']          | ['file:///some/dir']
        'a\\[1\\].txt' | true  | ['/work/a[1].txt']             | [null]             | ['file:///some/dir/a[1].txt']
        'a\\[1\\].{b,c}' | true | ['/work/a[[]1].[*b]', '/work/a[[]1].[*c]'] | ['/work', '/work'] | ['file:///some/dir', 'file:///some/dir']
        'a\\*.txt'     | true  | ['/work/a[*].txt']             | ['/work']          | ['file:///some/dir']
        'a\\\\b.txt'   | true  | ['/work/a\\b.txt']             | [null]             | ['file:///some/dir/a\\b.txt']
        '*\\\\b.txt'   | true  | ['/work/*[\\\\]b.txt']         | ['/work']          | ['file:///some/dir']
        '{x,y}.txt'    | false | ['/work/{x,y}.txt']            | [null]             | ['file:///some/dir/{x,y}.txt']
        '[ab].txt'     | false | ['/work/[ab].txt']             | [null]             | ['file:///some/dir/[ab].txt']
    }

    def 'should declare an output without a type as a wildcard for its name'() {
        given:
        def param = new FileOutParam(new Binding(), [])
        param.bind(PATTERN)
        param.glob = GLOB

        when:
        def outputs = outputsOf(param)

        then:
        outputs*.path == [PATH]
        outputs*.type == [null]
        outputs*.pathPrefix == ['/work']
        outputs*.url == ['file:///some/dir']

        where:
        PATTERN        | GLOB  | PATH
        'a.txt'        | true  | '/work/a.tx[*t]'
        'a b.txt'      | true  | '/work/a b.tx[*t]'
        'a\\[1\\].txt' | true  | '/work/a[[]1].tx[*t]'
        '*.txt'        | true  | '/work/*.txt'
        '[ab].txt'     | false | '/work/[[]ab].tx[*t]'
        '{x,y}.txt'    | false | '/work/{x,y}.tx[*t]'
    }

    /** The TES outputs that a task declares for a process output */
    def outputsOf(FileOutParam param, TesExecutor executor = null) {
        def task = Mock(TaskRun) {
            getInputFilesMap() >> [:]
            getOutputsByType(_) >> [(param): null]
        }
        task.getName() >> 'tes-task'
        task.getWorkDir() >> Paths.get('/some/dir')
        task.getConfig() >> new TaskConfig()
        task.getContainer() >> 'foo'
        def controlFiles = ['.command.', '.exitcode'].collect { "/work/$it".toString() }
        return new TesTaskHandler(task, executor ?: Mock(TesExecutor)).newTesTask().getOutputs().findAll { out -> !controlFiles.any { out.path.startsWith(it) } }
    }

    def 'should declare optional outputs as TES wildcards'() {
        given:
        def param = new FileOutParam(new Binding(), [])
        param.bind(PATTERN)
        param.type = 'file'
        param.glob = GLOB
        param.optional = OPTIONAL
        if( ARITY )
            param.setArity(ARITY)

        when:
        def outputs = outputsOf(param)

        then:
        outputs*.path == [PATH]
        outputs*.pathPrefix == [PREFIX]
        outputs*.url == [OUT_URL]

        where:
        PATTERN    | GLOB  | OPTIONAL | ARITY  | PATH                  | PREFIX  | OUT_URL
        'a.txt'    | true  | false    | null   | '/work/a.txt'         | null    | 'file:///some/dir/a.txt'
        'a.txt'    | true  | false    | '1'    | '/work/a.txt'         | null    | 'file:///some/dir/a.txt'
        'a.txt'    | true  | true     | null   | '/work/a.tx[*t]'      | '/work' | 'file:///some/dir'
        'a.txt'    | true  | false    | '0..*' | '/work/a.tx[*t]'      | '/work' | 'file:///some/dir'
        '[ab].txt' | false | true     | null   | '/work/[[]ab].tx[*t]' | '/work' | 'file:///some/dir'
        '.'        | true  | true     | null   | '/work/.'             | null    | 'file:///some/dir/.'
    }

    def 'should not use brackets for TES on Azure'() {
        given:
        def executor = Mock(TesExecutor)
        executor.getAzureStorageAccount() >> 'account'
        executor.getAzureWorkDirMapping() >> [localBase: '/some', azureUri: 'az://container/work']
        def param = new FileOutParam(new Binding(), [])
        param.bind(PATTERN)
        param.type = TYPE
        param.optional = true

        when:
        def outputs = outputsOf(param, executor)

        then:
        outputs*.path == [PATH]
        outputs*.type*.toString() == [OUT_TYPE]
        outputs.every { it.url.startsWith('az://account/container/work/dir') }

        where:
        PATTERN        | TYPE   | PATH                 | OUT_TYPE
        'a.txt'        | 'file' | '/work/a.txt'        | 'FILE'
        'a.txt'        | 'any'  | '/work/a.txt'        | 'FILE'
        'results'      | 'dir'  | '/work/results'      | 'DIRECTORY'
        'chunks/*.txt' | 'any'  | '/work/chunks/*.txt' | 'FILE'
    }

    def 'should declare the directories of outputs as TES wildcards'() {
        given:
        def param = new FileOutParam(new Binding(), [])
        param.bind(PATTERN)
        param.type = TYPE

        when:
        def outputs = outputsOf(param)

        then:
        outputs*.path == PATHS
        outputs.every { it.pathPrefix == '/work' && it.url == 'file:///some/dir' }
        outputs*.type*.toString().unique() == [OUT_TYPE]

        where:
        PATTERN           | TYPE   | PATHS                                      | OUT_TYPE
        'chunks/*.txt'    | 'any'  | ['/work/chunk[*s]/*.txt']                  | null
        'stats/n_seqs'    | 'any'  | ['/work/stat[*s]/n_seqs']                  | null
        'stats/n_seqs'    | 'file' | ['/work/stat[*s]/n_seqs']                  | 'FILE'
        'out/{x,y}.txt'   | 'any'  | ['/work/ou[*t]/x.txt', '/work/ou[*t]/y.txt'] | null
        '*_out/a.txt'     | 'any'  | ['/work/*_out/a.txt']                      | null
        'results'         | 'dir'  | ['/work/result[*s]']                       | 'DIRECTORY'
        'results'         | 'any'  | ['/work/result[*s]']                       | null
        'results'         | null   | ['/work/result[*s]']                       | null
        'out/results'     | 'dir'  | ['/work/ou[*t]/results']                   | 'DIRECTORY'
        'out*'            | 'dir'  | ['/work/out*']                             | 'DIRECTORY'
    }

    def 'should warn about output globs that cross directories'() {
        given:
        def appender = new ListAppender()
        appender.start()
        def logger = (Logger) LoggerFactory.getLogger(TesTaskHandler)
        logger.addAppender(appender)
        def param = new FileOutParam(new Binding(), [])
        param.bind(PATTERN)
        def task = Mock(TaskRun) {
            getInputFilesMap() >> [:]
            getOutputsByType(_) >> [(param): null]
            lazyName() >> 'foo'
        }
        task.getName() >> 'tes-task'
        task.getWorkDir() >> Paths.get('/some/dir')
        task.getConfig() >> new TaskConfig()
        task.getContainer() >> 'foo'

        when:
        new TesTaskHandler(task, Mock(TesExecutor)).newTesTask()

        then:
        appender.list.count { it.level == Level.WARN && it.formattedMessage.contains(PATTERN) } == COUNT

        cleanup:
        logger.detachAppender(appender)

        where:
        PATTERN     | COUNT
        '**.log'    | 1
        '*.log'     | 0
    }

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

    def 'should send declared outputs to the store dir, and control files to the work dir'() {

        given:
        def executor = Mock(TesExecutor)
        def param = Mock(FileOutParam) {
            getType() >> 'file'
            isGlob() >> true
            getFilePatterns(_, _) >> ['result.txt', 'part.*.tsv', '{x,y}.log']
        }
        def task = Mock(TaskRun) {
            getInputFilesMap() >> [:]
            getOutputsByType(FileOutParam) >> [(param): null]
            getName() >> 'tes-task'
            getWorkDir() >> Paths.get('/work/ab/cdef')
            getTargetDir() >> Paths.get('/store/results')
            getContainer() >> 'ubuntu'
            getConfig() >> new TaskConfig()
        }
        def handler = new TesTaskHandler(task, executor)

        when:
        // without the scheme of local paths, which other tests check
        def outputs = handler.newTesTask().outputs.collectEntries { [(it.path): it.url - 'file://'] }

        then:
        outputs['/work/.command.out'] == '/work/ab/cdef/.command.out'
        outputs['/work/.exitcode'] == '/work/ab/cdef/.exitcode'
        outputs['/work/result.txt'] == '/store/results/result.txt'
        outputs['/work/part.*.tsv'] == '/store/results'
        outputs['/work/x.lo[*g]'] == '/store/results'
        outputs['/work/y.lo[*g]'] == '/store/results'
    }

    // TES 1.1: with wildcards in `path`, `url` is the directory that the matches go to,
    // each at its path without `path_prefix`, and not a file. See issue #7
    def 'should send the directory as the URL of a wildcard, and the file as that of a file name'() {
        given:
        def param = Mock(FileOutParam) {
            getType() >> 'file'
            isGlob() >> true
            getFilePatterns(_, _) >> [PATTERN]
        }
        def task = Mock(TaskRun) {
            getInputFilesMap() >> [:]
            getOutputsByType(FileOutParam) >> [(param): null]
            getName() >> 'tes-task'
            getWorkDir() >> Paths.get('/some/dir')
            getContainer() >> 'ubuntu'
            getConfig() >> new TaskConfig()
        }

        when:
        def output = new TesTaskHandler(task, Mock(TesExecutor)).newTesTask().outputs.last()

        then:
        output.path == PATH
        output.pathPrefix == PREFIX
        output.url == OUT_URL

        where:
        PATTERN         | PATH                    | PREFIX  | OUT_URL
        'split.*.tsv'   | '/work/split.*.tsv'     | '/work' | 'file:///some/dir'
        'split.?.tsv'   | '/work/split.?.tsv'     | '/work' | 'file:///some/dir'
        'parts/*.tsv'   | '/work/part[*s]/*.tsv'  | '/work' | 'file:///some/dir'
        'split.1.tsv'   | '/work/split.1.tsv'     | null    | 'file:///some/dir/split.1.tsv'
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

    def 'should not make up an exit status when executor error has no executor logs'() {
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
        status == Integer.MAX_VALUE
    }

    def 'should map TES states to the task status'() {
        given:
        def client = Mock(TaskServiceApi) { getTask('tes-123', _) >> new TesTask().state(STATE) }
        def executor = Mock(TesExecutor) { getClient() >> client }
        def task = new TaskRun(name: 'foo', workDir: Paths.get('.'))
        def handler = new TesTaskHandler(task, executor)
        handler.@requestId = 'tes-123'
        handler.status = TaskStatus.SUBMITTED

        expect:
        handler.checkIfRunning() == STARTED
        handler.checkIfCompleted() == COMPLETED
        (task.error instanceof NodeTerminationException) == PREEMPTED

        where:
        STATE                   | STARTED | COMPLETED | PREEMPTED
        TesState.QUEUED         | false   | false     | false
        TesState.RUNNING        | true    | false     | false
        TesState.CANCELING      | true    | false     | false
        TesState.COMPLETE       | true    | true      | false
        TesState.EXECUTOR_ERROR | true    | true      | false
        TesState.SYSTEM_ERROR   | true    | true      | false
        TesState.CANCELED       | true    | true      | false
        TesState.PREEMPTED      | true    | true      | true
    }

    def 'should retry a task preempted by the TES server'() {
        given:
        def server = new WireMockServer(WireMockConfiguration.options().dynamicPort())
        server.start()
        ['QUEUED', 'PREEMPTED'].eachWithIndex { state, i ->
            server.stubFor(get(urlPathEqualTo('/v1/tasks/tes-123'))
                .inScenario('preemption')
                .whenScenarioStateIs(i == 0 ? 'Started' : state)
                .willReturn(okJson(/{"id": "tes-123", "state": "$state"}/)))
        }
        and:
        def client = new TaskServiceApi(new ApiClient().setBasePath("http://localhost:${server.port()}"))
        def executor = Mock(TesExecutor) { getClient() >> client }
        def execService = Mock(ExecutorService)
        def session = Mock(Session) { getExecService() >> execService }
        def processor = Spy(TaskProcessor) { getProcessEnvironment() >> [:] }
        processor.@session = session
        processor.@executor = executor
        // the default error strategy, which doesn't retry failed tasks
        def task = new TaskRun(name: 'foo', workDir: Paths.get('.'), config: new TaskConfig(), context: new TaskContext(holder: [:]), processor: processor)
        def handler = new TesTaskHandler(task, executor)
        handler.@requestId = 'tes-123'
        handler.status = TaskStatus.SUBMITTED

        expect:
        !handler.checkIfRunning()
        !handler.checkIfCompleted()

        when:
        server.setScenarioState('preemption', 'PREEMPTED')
        then:
        handler.checkIfRunning()
        handler.checkIfCompleted()
        and:
        handler.status == TaskStatus.COMPLETED
        task.error instanceof NodeTerminationException
        task.error.message == 'TES task tes-123 was preempted'
        task.exitStatus == Integer.MAX_VALUE

        when:
        def action = processor.finalizeTask(handler)
        then:
        1 * execService.submit(_)
        action == ErrorStrategy.RETRY
        task.failed

        cleanup:
        server?.stop()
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
        outputs*.url == ['.command.out', '.command.err', '.command.log', '.exitcode', *EXPECTED].collect { "file:///some/dir/$it".toString() }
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

    // The Gen3 Workflow integration tests and the demo (demo/web/live.js) find the
    // TES task IDs in Nextflow's log by this line: changing it breaks them
    def 'should log the ID of a submitted task in the form that other tools read' () {
        given:
        def appender = new ListAppender()
        def logger = (Logger) LoggerFactory.getLogger(TesTaskHandler)
        appender.start()
        logger.addAppender(appender)
        and:
        def handler = Spy(TesTaskHandler)
        handler.@client = Mock(TaskServiceApi) { createTask(_) >> new TesCreateTaskResponse(id: 'dac45sp88r2s73a7f5bg') }
        handler.@executor = Mock(TesExecutor)
        handler.task = Mock(TaskRun)
        handler.newTesBashBuilder(_, _) >> Mock(TesBashBuilder)
        handler.newTesTask() >> new TesTask(name: 'sayHello (3)')

        when:
        handler.submit()
        then:
        appender.list.findAll { it.level == Level.INFO }*.formattedMessage == ['[TES] Created task with ID: dac45sp88r2s73a7f5bg, name: sayHello (3)']

        cleanup:
        logger.detachAppender(appender)
    }

}
