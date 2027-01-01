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

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import nextflow.Session
import nextflow.processor.TaskConfig
import nextflow.processor.TaskProcessor
import nextflow.processor.TaskRun
import nextflow.util.Duration
import org.slf4j.LoggerFactory
import spock.lang.Specification
import spock.lang.Unroll

/**
 * Tests the warnings about process directives that the TES executor ignores,
 * from the creation of the task handlers.
 */
class IgnoredDirectivesTest extends Specification {

    static final List<String> PER_PROCESS = ['accelerator', 'machineType', 'clusterOptions', 'queue', 'containerOptions']

    // of the package: the class that logs doesn't matter
    Logger logger = LoggerFactory.getLogger('nextflow.ga4gh.tes.executor') as Logger
    ListAppender<ILoggingEvent> events = new ListAppender<ILoggingEvent>()
    TesExecutor executor = new TesExecutor(session: new Session())

    def setup() {
        events.start()
        logger.addAppender(events)
    }

    def cleanup() {
        logger.detachAppender(events)
    }

    private List<String> warnings() {
        events.list.findAll { it.level == Level.WARN }*.formattedMessage
    }

    private TaskConfig submit(String process, Map directives, Map context = [:]) {
        final config = new TaskConfig(directives)
        config.setContext(context)
        final task = Mock(TaskRun) {
            getProcessor() >> Mock(TaskProcessor) { getName() >> process }
            getName() >> "$process (1)"
            getWorkDir() >> Path.of('/work/ab/cdef')
            getConfig() >> config
        }
        assert executor.createTaskHandler(task) instanceof TesTaskHandler
        return config
    }

    @Unroll
    def 'should warn that #DIRECTIVE is ignored'() {
        when:
        submit('TRAIN', [(DIRECTIVE): VALUE])

        then:
        warnings().size() == 1
        warnings()[0].startsWith("[TES] Directive `$DIRECTIVE` of process `TRAIN` is ignored -- ")
        warnings()[0].contains(HINT)

        where:
        DIRECTIVE          | VALUE                        | HINT
        'accelerator'      | 1                            | '`ext.tesBackendParameters`'
        'accelerator'      | [limit: 1, type: 'nvidia']   | '`ext.tesBackendParameters`'
        'accelerator'      | [type: 'nvidia']             | '`ext.tesBackendParameters`'
        'machineType'      | 'n1-highmem-8'               | '`ext.tesBackendParameters`'
        'clusterOptions'   | ['--gres=gpu:1', '-A foo']   | '`ext.tesBackendParameters`'
        'queue'            | 'long'                       | '`ext.tesZones`'
        'containerOptions' | '--gpus all'                 | 'TES has no equivalent'
        'containerOptions' | [gpus: 'all']                | 'TES has no equivalent'
        'time'             | '1h'                         | 'no time limit'
        'time'             | Duration.of('1h')            | 'no time limit'
    }

    def 'should warn once per process and directive'() {
        given:
        def directives = PER_PROCESS.collectEntries { [it, 'x'] }

        when: 'several tasks, and retries'
        for( String process : ['A', 'B', 'A'] ) {
            submit(process, directives, [attempt: 1])
            submit(process, directives, [attempt: 2])
        }

        then:
        warnings().size() == 2 * PER_PROCESS.size()
        ['A', 'B'].every { process ->
            PER_PROCESS.every { name -> warnings().count { it.contains("`$name` of process `$process`") } == 1 }
        }
    }

    def 'should warn about time once per run'() {
        when:
        submit('A', [time: '1h'])
        submit('A', [time: '2h'])
        submit('B', [time: '1h'])

        then:
        warnings().size() == 1

        when: 'another run'
        executor = new TesExecutor(session: new Session())
        submit('A', [time: '1h'])

        then:
        warnings().size() == 2
    }

    @Unroll
    def 'should not warn without a value: #DIRECTIVES'() {
        when:
        submit('TRAIN', DIRECTIVES)

        then:
        warnings() == []

        where:
        DIRECTIVES << [
            [:],
            [cpus: 2, memory: '1 GB', disk: '10 GB', resourceLabels: [a: 'b'], arch: 'arm64', maxSubmitAwait: '1h'],
            [accelerator: null, machineType: null, clusterOptions: null, queue: null, containerOptions: null, time: null],
            [clusterOptions: [], queue: '', containerOptions: ''],
            [accelerator: 0],
            [accelerator: [limit: 0]],
            [accelerator: { 0 }, queue: { null }, containerOptions: { '' }]
        ]
    }

    def 'should evaluate closures for each task until one has a value'() {
        given:
        def directives = [queue: { attempt > 1 ? 'long' : null }, containerOptions: "${-> attempt > 1 ? '--gpus all' : ''}"]

        when:
        submit('TRAIN', directives, [attempt: 1])
        then:
        warnings() == []

        when:
        submit('TRAIN', directives, [attempt: 2])
        submit('TRAIN', directives, [attempt: 3])
        then:
        warnings().size() == 2
    }

    def 'should not evaluate a closure twice for a task'() {
        given:
        def count = 0

        when:
        def config = submit('TRAIN', [time: { count++; '1h' }])
        then:
        config.getTime() == Duration.of('1h')
        count == 1
        warnings().size() == 1
    }

    @Unroll
    def 'should ignore a directive that cannot be evaluated: #CASE'() {
        when:
        submit('TRAIN', [accelerator: VALUE, queue: 'long'])

        then: 'the task is not affected, and other directives are reported'
        warnings().size() == 1
        warnings()[0].contains('`queue`')

        where:
        CASE               | VALUE
        'exception'        | { throw new IllegalStateException('oops') }
        'error'            | { assert false }
        'missing property' | { missing.foo }
    }

    @Unroll
    def 'should not warn when the process has the option for TES: #EXT'() {
        when:
        submit('TRAIN', PER_PROCESS.collectEntries { [it, 'x'] } + [ext: EXT])

        then:
        PER_PROCESS.findAll { name -> warnings().any { it.contains("`$name`") } } == EXPECTED

        where:
        EXT                                       | EXPECTED
        [tesBackendParameters: [gpu_count: 1]]    | ['containerOptions']
        [tesBackendParameters: { [gpu_count: 1] }]| ['containerOptions']
        [tesZones: ['a']]                         | ['accelerator', 'machineType', 'clusterOptions', 'containerOptions']
        [tesBackendParameters: [:], args: '-x']   | PER_PROCESS
    }
}
