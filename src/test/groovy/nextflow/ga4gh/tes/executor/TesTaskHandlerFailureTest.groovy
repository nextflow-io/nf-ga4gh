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
import groovy.json.JsonOutput
import groovyx.gpars.agent.Agent
import nextflow.Session
import nextflow.exception.ProcessException
import nextflow.ga4gh.tes.client.ApiClient
import nextflow.ga4gh.tes.client.api.TaskServiceApi
import nextflow.processor.ErrorStrategy
import nextflow.processor.StateObj
import nextflow.processor.TaskConfig
import nextflow.processor.TaskContext
import nextflow.processor.TaskFault
import nextflow.processor.TaskProcessor
import nextflow.processor.TaskRun
import nextflow.processor.TaskStatus
import nextflow.script.ScriptType
import org.slf4j.LoggerFactory
import spock.lang.Shared
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.file.Path
import java.util.concurrent.ExecutorService

import static com.github.tomakehurst.wiremock.client.WireMock.*

/**
 * Tests what a failed TES task looks like to the user: the responses of a real
 * embedded HTTP server (WireMock) go through Nextflow's own error handling.
 */
class TesTaskHandlerFailureTest extends Specification {

    static final int NONE = Integer.MAX_VALUE

    static final String UPLOAD_ERROR = "level='error' msg='System error' error='upload failed: no space left on device'"

    @Shared
    WireMockServer wireMock

    @TempDir
    Path workDir

    ExecutorService execService = Mock()

    ListAppender appender = new ListAppender()

    def setupSpec() {
        wireMock = new WireMockServer(WireMockConfiguration.options().dynamicPort())
        wireMock.start()
    }

    def cleanupSpec() {
        wireMock?.stop()
    }

    def setup() {
        wireMock.resetAll()
        // Nextflow only reports the first error of a run
        TaskProcessor.reset()
        appender.start()
        logger().addAppender(appender)
    }

    def cleanup() {
        logger().detachAppender(appender)
    }

    static Logger logger() { (Logger) LoggerFactory.getLogger(TesTaskHandler) }

    List<String> warnings() {
        appender.list.findAll { it.level == Level.WARN }*.formattedMessage
    }

    static Map executorLog(Map log) {
        [start_time: '2026-01-02T10:00:05Z', end_time: '2026-01-02T10:00:09Z', stdout: '', stderr: ''] + log
    }

    /** Stubs the TES server, with a first attempt of its own that must be ignored */
    void stubTask(String state, List<Map> executorLogs, List<String> systemLogs) {
        final first = [
            logs: [executorLog(exit_code: 99)],
            start_time: '2026-01-02T09:00:00Z', end_time: '2026-01-02T09:01:00Z',
            outputs: [], system_logs: ['first attempt'] ]
        final last = [
            logs: executorLogs,
            metadata: [hostname: 'worker-1'],
            start_time: '2026-01-02T10:00:00Z', end_time: '2026-01-02T10:01:00Z',
            outputs: [], system_logs: systemLogs ]
        final full = [
            id: 'tes-123', state: state, name: 'foo',
            inputs: [[url: 's3://bucket/work/.command.sh', path: '/work/.command.sh', type: 'FILE']],
            outputs: [[url: 's3://bucket/work/.command.out', path: '/work/.command.out', type: 'FILE']],
            resources: [cpu_cores: 1, ram_gb: 2.0d, disk_gb: 10.0d, preemptible: false],
            executors: [[image: 'ubuntu:24.04', command: ['bash', '/work/.command.run'], workdir: '/work']],
            logs: [first, last],
            creation_time: '2026-01-02T08:59:00Z' ]
        wireMock.stubFor(get(urlPathEqualTo('/v1/tasks/tes-123'))
            .withQueryParam('view', absent())
            .willReturn(okJson(JsonOutput.toJson([id: 'tes-123', state: state]))))
        wireMock.stubFor(get(urlPathEqualTo('/v1/tasks/tes-123'))
            .withQueryParam('view', equalTo('FULL'))
            .willReturn(okJson(JsonOutput.toJson(full))))
    }

    TesTaskHandler handler(Map config = [:]) {
        final client = new TaskServiceApi(new ApiClient(basePath: "http://127.0.0.1:${wireMock.port()}"))
        final executor = Mock(TesExecutor) { getClient() >> client }
        final session = Mock(Session) { getExecService() >> execService }
        final processor = Spy(TaskProcessor) { getProcessEnvironment() >> [:] }
        processor.@session = session
        processor.@executor = executor
        processor.@state = new Agent<StateObj>(new StateObj())
        final context = new TaskContext(holder: [:])
        final taskConfig = new TaskConfig([maxErrors: -1] + config)  // Nextflow's default
        taskConfig.setContext(context)
        context.put('task', taskConfig)
        final task = new TaskRun(name: 'foo', workDir: workDir, type: ScriptType.SCRIPTLET, script: 'my-command',
            config: taskConfig, context: context, processor: processor)
        final result = new TesTaskHandler(task, executor)
        result.@requestId = 'tes-123'
        result.status = TaskStatus.RUNNING
        return result
    }

    def finalizeTask(TesTaskHandler handler) {
        assert handler.checkIfCompleted()
        assert handler.status == TaskStatus.COMPLETED
        return handler.task.processor.finalizeTask(handler)
    }

    def 'should report the failure of a task'() {
        given:
        stubTask(STATE, EXIT_CODES.collect { executorLog(it != null ? [exit_code: it] : [:]) }, ['preparing', UPLOAD_ERROR])
        def handler = handler()

        when:
        def fault = finalizeTask(handler)

        then:
        0 * execService.submit(_)
        fault instanceof TaskFault
        handler.task.exitStatus == STATUS
        fault.report.contains("Caused by:\n  $CAUSE\n")
        fault.report.contains("Command exit status:\n  ${STATUS == NONE ? '-' : STATUS}\n")
        !fault.report.contains('first attempt')
        (handler.task.error instanceof ProcessException) == SERVER_ERROR
        fault.report.contains("  preparing\n  $UPLOAD_ERROR\n") == SERVER_ERROR

        where:
        STATE            | EXIT_CODES | STATUS | SERVER_ERROR | CAUSE
        'SYSTEM_ERROR'   | []         | NONE   | true         | 'The TES server failed task tes-123 with status SYSTEM_ERROR:'
        'SYSTEM_ERROR'   | [0]        | NONE   | true         | 'The TES server failed task tes-123 with status SYSTEM_ERROR:'
        'SYSTEM_ERROR'   | [0, 3]     | 3      | true         | 'The TES server failed task tes-123 with status SYSTEM_ERROR, after its command exited with status 3:'
        'CANCELED'       | []         | NONE   | true         | 'The TES server cancelled task tes-123:'
        'CANCELED'       | [137]      | NONE   | true         | 'The TES server cancelled task tes-123:'
        'EXECUTOR_ERROR' | [0, 3]     | 3      | false        | 'Process `foo` terminated with an error exit status (3)'
        'EXECUTOR_ERROR' | [1]        | 1      | false        | 'Process `foo` terminated with an error exit status (1)'
        'EXECUTOR_ERROR' | [null]     | NONE   | true         | 'TES task tes-123 failed with status EXECUTOR_ERROR, but the TES server reported no exit code:'
        'EXECUTOR_ERROR' | []         | NONE   | true         | 'TES task tes-123 failed with status EXECUTOR_ERROR, but the TES server reported no exit code:'
        'EXECUTOR_ERROR' | [0]        | NONE   | true         | 'TES task tes-123 failed with status EXECUTOR_ERROR, but the TES server reported exit code 0:'
    }

    def 'should say so when the server gives no reason'() {
        given:
        stubTask('SYSTEM_ERROR', [], LOGS)

        expect:
        finalizeTask(handler()).report.contains(
            'Caused by:\n  The TES server failed task tes-123 with status SYSTEM_ERROR, without giving a reason in its system logs\n')

        where:
        LOGS << [null, [], ['', ' \n']]
    }

    def 'should apply the error strategy to a task failed by the server'() {
        given:
        stubTask(STATE, [], [UPLOAD_ERROR])
        def handler = handler(errorStrategy: STRATEGY, maxRetries: 2)
        handler.task.failCount = FAILURES

        when:
        def action = finalizeTask(handler)

        then:
        (EXPECTED == ErrorStrategy.RETRY ? 1 : 0) * execService.submit(_)
        (action instanceof TaskFault ? ErrorStrategy.TERMINATE : action) == EXPECTED
        handler.task.failCount == FAILURES + 1
        and: 'the reason is shown even if Nextflow does not end the run'
        warnings().size() == 1
        warnings()[0].contains(UPLOAD_ERROR)

        where:
        STATE          | STRATEGY                                                           | FAILURES | EXPECTED
        'SYSTEM_ERROR' | 'retry'                                                            | 0        | ErrorStrategy.RETRY
        'SYSTEM_ERROR' | 'retry'                                                            | 2        | ErrorStrategy.TERMINATE
        'SYSTEM_ERROR' | 'ignore'                                                           | 0        | ErrorStrategy.IGNORE
        'SYSTEM_ERROR' | 'terminate'                                                        | 0        | ErrorStrategy.TERMINATE
        'CANCELED'     | 'retry'                                                            | 0        | ErrorStrategy.RETRY
        'CANCELED'     | 'retry'                                                            | 2        | ErrorStrategy.TERMINATE
        and: 'the example of the README'
        'SYSTEM_ERROR' | { task.exitStatus == Integer.MAX_VALUE ? 'retry' : 'terminate' } | 0        | ErrorStrategy.RETRY
        'CANCELED'     | { task.exitStatus == Integer.MAX_VALUE ? 'retry' : 'terminate' } | 0        | ErrorStrategy.RETRY
        'SYSTEM_ERROR' | { task.exitStatus in 137..140 ? 'retry' : 'terminate' }           | 0        | ErrorStrategy.TERMINATE
    }

    def 'should not retry a script error with the example of the README'() {
        given:
        stubTask('EXECUTOR_ERROR', [executorLog(exit_code: 1)], [])

        when:
        def action = finalizeTask(handler(errorStrategy: { task.exitStatus == Integer.MAX_VALUE ? 'retry' : 'finish' }, maxRetries: 2))

        then:
        0 * execService.submit(_)
        action instanceof TaskFault
    }

    def 'should log a short message for a script error'() {
        given:
        def output = (1..50).collect { "line $it" }.join('\n')
        stubTask('EXECUTOR_ERROR', [executorLog(exit_code: 3, stdout: output, stderr: STDERR ?: output)], ['container exited'])

        when:
        finalizeTask(handler())

        then:
        def tail = (41..50).collect { "    line $it" }.join('\n')
        warnings() == [
            '[TES] Task [id: tes-123, name: foo] failed with status `EXECUTOR_ERROR` and exit code 3\n' +
            '  system logs:\n    container exited\n' +
            (STDERR ? "  stderr:\n    $STDERR\n  stdout:\n$tail" : "  stderr:\n$tail") ]

        where: 'the same text is only shown once'
        STDERR << ['command not found', null]
    }

    def 'should not repeat all system logs in the message for a server error'() {
        given:
        stubTask('SYSTEM_ERROR', [executorLog(exit_code: 0, stdout: 'all done')], ['preparing', UPLOAD_ERROR])

        when:
        finalizeTask(handler())

        then:
        warnings() == [
            '[TES] Task [id: tes-123, name: foo] failed with status `SYSTEM_ERROR` and exit code 0\n' +
            "  system logs:\n    $UPLOAD_ERROR\n" +
            '  stdout:\n    all done' ]
    }

    def 'should not show credentials'() {
        given:
        def url = 'https://bucket.s3.amazonaws.com/a.txt?X-Amz-Credential=SECRET&X-Amz-Signature=SECRET'
        stubTask('SYSTEM_ERROR', [executorLog(stdout: "wget $url", stderr: "GET $url: 403")], ["Put \"$url\": denied"])

        when:
        def fault = finalizeTask(handler())

        then:
        fault.report.contains('  Put "https://bucket.s3.amazonaws.com/a.txt?<redacted>": denied\n')
        !fault.report.contains('SECRET')
        appender.list.size() > 0
        !appender.list.any { it.formattedMessage.contains('SECRET') }
    }

    def 'should get the end of a log without credentials'() {
        expect:
        TesTaskHandler.logTail(TEXT) == EXPECTED

        where:
        TEXT                                                | EXPECTED
        null                                                | null
        ' \n\n'                                             | null
        'a\n\nb  \n'                                        | 'a\nb'
        (1..12).join('\n')                                  | (3..12).join('\n')
        'x' * 1001                                          | '...' + 'x' * 1000
        "https://host/a?sig=SECRET${'x' * 2000}"            | 'https://host/a?<redacted>'
        'https://host/a?SECRET, retrying'                   | 'https://host/a?<redacted> retrying'
        'PUT /bucket/a?sig=SECRET&x=1 failed'               | 'PUT /bucket/a?<redacted> failed'
        "url='https://user:SECRET@host/a' b"                | "url='https://<redacted>@host/a' b"
        'copy s3://bucket/a@b?c to file:///work/a? really?' | 'copy s3://bucket/a@b?<redacted> to file:///work/a? really?'
    }
}
