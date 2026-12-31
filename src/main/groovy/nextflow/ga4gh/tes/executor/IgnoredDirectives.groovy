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

import java.util.concurrent.ConcurrentHashMap

import groovy.transform.CompileStatic
import groovy.util.logging.Slf4j
import nextflow.processor.TaskConfig
import nextflow.processor.TaskRun

/**
 * Warns about the process directives that have no effect with the TES
 * executor, once per process and directive.
 *
 * Keep an instance per executor, i.e. per run. It has its own record of what
 * was reported, rather than using {@code log.warn1}, so that directives aren't
 * evaluated again for each task, and tasks that run for longer than the time
 * for which {@code warn1} suppresses a message don't repeat it.
 */
@Slf4j
@CompileStatic
class IgnoredDirectives {

    static final private String BACKEND_HINT = 'if your TES server has an equivalent, set it with `ext.tesBackendParameters` (see the documentation of the server)'

    /** The ignored directives, and what to tell the user about each */
    static final private Map<String,String> HINTS = [
        accelerator: BACKEND_HINT,
        machineType: BACKEND_HINT,
        clusterOptions: BACKEND_HINT,
        queue: 'if your TES server has an equivalent, set it with `ext.tesBackendParameters` or `ext.tesZones` (see the documentation of the server)',
        containerOptions: 'TES has no equivalent',
        time: 'TES has no equivalent, so tasks have no time limit, unless the server sets one. This applies to all processes, and is only reported once'
    ]

    private final Set<String> reported = ConcurrentHashMap.newKeySet()

    /**
     * Report the ignored directives that this task sets. The task must be ready
     * to submit, because directives can be closures that depend on it. It never
     * fails: a directive that can't be evaluated is left alone, as it was
     * before, and tried again with the next task.
     */
    void check(TaskRun task) {
        for( final entry : HINTS.entrySet() ) {
            final directive = entry.key
            try {
                final process = task.processor.name
                // pipelines commonly set `time` for every process: report it once per run
                final key = directive == 'time' ? directive : "$directive:$process".toString()
                if( reported.contains(key) || !isSet(task.config, directive) || hasReplacement(task.config, directive) )
                    continue
                if( reported.add(key) )
                    log.warn "[TES] Directive `$directive` of process `$process` is ignored -- ${entry.value}"
            }
            // also errors, e.g. from an `assert` in a closure
            catch( Throwable e ) {
                log.trace "[TES] Cannot evaluate directive `$directive` of task `$task.name` | $e"
            }
        }
    }

    /**
     * Whether a directive has a value for this task. A closure can return an
     * empty one or 0, e.g. `accelerator = { params.gpu ? 1 : 0 }`. Nextflow
     * keeps `accelerator 0` in the process body as `[limit: 0]`.
     */
    private boolean isSet(TaskConfig config, String directive) {
        // `get` caches the value, so a closure isn't evaluated again when
        // Nextflow reads the directive for the trace
        final value = config.get(directive)
        return value instanceof Map && value.limit == 0 ? false : value as boolean
    }

    /**
     * Whether the process also has the TES options that the warning would
     * suggest: it can keep the directive for other executors
     */
    private boolean hasReplacement(TaskConfig config, String directive) {
        final hint = HINTS[directive]
        final ext = config.get('ext') as Map
        return ['tesBackendParameters', 'tesZones'].any { hint.contains("ext.$it") && ext?.get(it) }
    }

}
