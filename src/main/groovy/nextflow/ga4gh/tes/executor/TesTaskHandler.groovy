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

import nextflow.ga4gh.tes.client.model.TesFileType
import nextflow.ga4gh.tes.util.AzureBlobUrlNormalizer
import nextflow.ga4gh.tes.util.GlobPattern
import nextflow.processor.TaskBean

import static nextflow.processor.TaskStatus.COMPLETED
import static nextflow.processor.TaskStatus.RUNNING

import java.nio.file.Path

import dev.failsafe.CircuitBreaker
import groovy.transform.CompileStatic
import groovy.util.logging.Slf4j
import nextflow.exception.NodeTerminationException
import nextflow.exception.ProcessException
import nextflow.exception.ProcessUnrecoverableException
import nextflow.ga4gh.tes.client.ApiException
import nextflow.executor.BashWrapperBuilder
import nextflow.ga4gh.tes.client.api.TaskServiceApi
import nextflow.ga4gh.tes.client.model.TesExecutor as TesExecutorModel
import nextflow.ga4gh.tes.client.model.TesInput
import nextflow.ga4gh.tes.client.model.TesOutput
import nextflow.ga4gh.tes.client.model.TesResources
import nextflow.ga4gh.tes.client.model.TesState
import nextflow.ga4gh.tes.client.model.TesTask
import nextflow.ga4gh.tes.client.model.TesTaskLog
import nextflow.ga4gh.tes.client.model.TesExecutorLog
import nextflow.processor.TaskConfig
import nextflow.processor.TaskHandler
import nextflow.processor.TaskRun
import nextflow.processor.TaskStatus
import nextflow.script.params.FileOutParam
import nextflow.trace.TraceRecord
import nextflow.util.Duration
import nextflow.util.Escape
import nextflow.util.MemoryUnit
/**
 * Handle execution phases for a task executed by a TES executor
 *
 * @author Paolo Di Tommaso <paolo.ditommaso@gmail.com>
 */
@Slf4j
@CompileStatic
class TesTaskHandler extends TaskHandler {

    static final private String WORK_DIR = '/work'

    final List<TesState> COMPLETE_STATUSES = [TesState.COMPLETE, TesState.EXECUTOR_ERROR, TesState.SYSTEM_ERROR, TesState.CANCELED, TesState.PREEMPTED]

    final List<TesState> STARTED_STATUSES = [TesState.INITIALIZING, TesState.RUNNING, TesState.PAUSED, TesState.CANCELING] + COMPLETE_STATUSES

    /** HTTP statuses of errors that may go away; 0 is for requests that got no response */
    static final private List<Integer> TRANSIENT_ERRORS = [0, 429, 500, 502, 503, 504]

    /** How much of a TES log to show: the last lines, and at most this many characters of them */
    static final private int MAX_LOG_LINES = 10
    static final private int MAX_LOG_CHARS = 1000

    private TesExecutor executor

    private final Path exitFile

    private final Path wrapperFile

    private final Path outputFile

    private final Path errorFile

    private final Path logFile

    private final Path scriptFile

    private final Path inputFile

    private final Path traceFile

    private TaskServiceApi client

    private String requestId

    /** Shared by all tasks, see {@link TesExecutor#getPollBreaker()} */
    private CircuitBreaker pollBreaker

    /** How long the polls of a task may keep failing before giving up */
    private Duration maxPollFailure = Duration.of('5m')

    /** When the polls started to fail (`System.nanoTime`), for each TES view */
    private final Map<String,Long> failingSince = new HashMap<>()

    /** only for testing purpose -- do not use */
    protected TesTaskHandler() {}

    TesTaskHandler(TaskRun task, TesExecutor executor) {
        super(task)
        this.executor = executor
        this.client = executor.getClient()
        this.pollBreaker = executor.getPollBreaker()

        this.logFile = task.workDir.resolve(TaskRun.CMD_LOG)
        this.scriptFile = task.workDir.resolve(TaskRun.CMD_SCRIPT)
        this.inputFile =  task.workDir.resolve(TaskRun.CMD_INFILE)
        this.outputFile = task.workDir.resolve(TaskRun.CMD_OUTFILE)
        this.errorFile = task.workDir.resolve(TaskRun.CMD_ERRFILE)
        this.exitFile = task.workDir.resolve(TaskRun.CMD_EXIT)
        this.wrapperFile = task.workDir.resolve(TaskRun.CMD_RUN)
        this.traceFile = task.workDir.resolve(TaskRun.CMD_TRACE)
    }

    protected String getRequestId() { requestId }

    /**
     * Gets the task from the TES server. The polls of all tasks share one thread,
     * so this doesn't wait and retry after a transient error: the next poll does.
     *
     * @return The task, or {@code null} to try again at the next poll
     */
    private TesTask pollTask(String view) {
        if( pollBreaker?.tryAcquirePermit() == false )
            return null

        try {
            final response = client.getTask(requestId, view)
            if( response == null )
                throw new ApiException("Empty response for TES task: $requestId")
            pollBreaker?.recordSuccess()
            failingSince.remove(view)
            return response
        }
        catch( Exception e ) {
            if( !isTransient(e) ) {
                // the server did answer
                pollBreaker?.recordSuccess()
                throw e
            }
            pollBreaker?.recordFailure()
            final now = System.nanoTime()
            failingSince.putIfAbsent(view, now)
            if( now - failingSince.get(view) >= maxPollFailure.toMillis() * 1_000_000 ) {
                log.warn "[TES] Giving up on task [id: $requestId, name: $task.name]: its status could not be read for ${maxPollFailure} -- ${e.message}"
                throw e
            }
            log.debug "[TES] Cannot get the status of task [id: $requestId, name: $task.name], will retry -- ${e.message}"
            return null
        }
    }

    static private boolean isTransient(Exception e) {
        return e instanceof ApiException && ((ApiException) e).code in TRANSIENT_ERRORS
    }

    @Override
    boolean checkIfRunning() {

        if( requestId && isSubmitted() ) {
            final response = pollTask(null)
            final started = response?.state in STARTED_STATUSES
            if( started ) {
                log.trace "[TES] Task started > $task.name"
                status = RUNNING
                return true
            }
        }

        return false
    }

    @Override
    boolean checkIfCompleted() {
        if( !isRunning() ) {
            return false
        }

        final response = pollTask(null)
        if( response == null )
            return false
        normalizeTaskUrls(response)
        if( response.state in COMPLETE_STATUSES ) {
            final preempted = response.state == TesState.PREEMPTED
            final exitStatus = preempted ? null : readExitStatus()
            if( exitStatus == null && !preempted )
                return false
            // finalize the task
            log.trace "[TES] Task completed > $task.name"
            if( preempted ) {
                // not a failure of the script: Nextflow always retries a task with
                // this error, whatever its error strategy, as for evicted K8s pods
                log.warn "[TES] Task [id: $requestId, name: $task.name] was preempted by the TES server"
                task.error = new NodeTerminationException("TES task $requestId was preempted")
            }
            else {
                task.exitStatus = exitStatus
            }
            task.stdout = outputFile
            task.stderr = errorFile
            status = COMPLETED
            return true
        }

        return false
    }

    /**
     * Reads the exit status, and sets the task error when the failure isn't (only)
     * that of the task script. A task with an error but without an exit status keeps
     * {@code Integer.MAX_VALUE}, Nextflow's value for a missing one.
     *
     * @return The exit status, or {@code null} to try again at the next poll
     */
    private Integer readExitStatus() {
        try {
            TesTask tesTask = pollTask('FULL')
            if( tesTask == null )
                return null
            normalizeTaskUrls(tesTask)
            if (tesTask.state == TesState.COMPLETE) {
                return 0
            }

            // TES servers may retry a task: per the spec the *last* TesTaskLog is
            // authoritative, and within it the last executor log is the one that ran last
            final TesTaskLog tesTaskLog = tesTask.logs ? tesTask.logs.last() : null
            final TesExecutorLog tesExecutorLog = tesTaskLog?.logs ? tesTaskLog.logs.last() : null
            // the exit code of a cancelled task is that of the kill, not of the script
            final exitCode = tesTask.state != TesState.CANCELED ? tesExecutorLog?.exitCode : null
            final cause = getServerError(tesTask.state, exitCode)
            if( cause ) {
                final reason = logTail(tesTaskLog?.systemLogs?.join('\n'))
                task.error = new ProcessException(reason ? "$cause:\n$reason" : "$cause, without giving a reason in its system logs")
            }
            logFailure(tesTask.state, exitCode, tesTaskLog, tesExecutorLog)
            return exitCode ?: Integer.MAX_VALUE
        }
        catch( Exception e ) {
            log.trace "[TES] Cannot read exitstatus for task: `$task.name` | ${e.message}"
            return Integer.MAX_VALUE
        }
    }

    /**
     * @return What to report for a failed task instead of just its exit status,
     *      or {@code null} if the task script failed and its exit code is known
     */
    private String getServerError(TesState state, Integer exitCode) {
        if( state == TesState.CANCELED )
            return "The TES server cancelled task $requestId"
        if( state == TesState.EXECUTOR_ERROR ) {
            if( exitCode )
                return null
            return "TES task $requestId failed with status $state, but the TES server reported ${exitCode == null ? 'no exit code' : 'exit code 0'}"
        }
        // the script may have failed first, e.g. when the server then misses its outputs
        return "The TES server failed task $requestId with status $state" + (exitCode ? ", after its command exited with status $exitCode" : '')
    }

    /**
     * Logs why a task failed. Nextflow only shows the task error when it ends the run,
     * not when it retries or ignores the task, so this gives the last system log as well.
     */
    private void logFailure(TesState state, Integer exitCode, TesTaskLog taskLog, TesExecutorLog executorLog) {
        final message = new StringBuilder("[TES] Task [id: $requestId, name: $task.name] failed with status `$state`")
        if( exitCode != null )
            message << " and exit code $exitCode"
        final stderr = logTail(executorLog?.stderr)
        final stdout = logTail(executorLog?.stdout)
        final sections = [
            'system logs': logTail(taskLog?.systemLogs?.join('\n'), task.error ? 1 : MAX_LOG_LINES),
            stderr: stderr,
            stdout: stdout != stderr ? stdout : null ]
        for( final section : sections.entrySet() ) {
            if( section.value )
                message << "\n  ${section.key}:\n" << section.value.readLines().collect { "    $it" }.join('\n')
        }
        log.warn(message.toString())
    }

    /**
     * @return The end of a log, without credentials, or {@code null} if it is blank
     */
    static protected String logTail(String text, int maxLines = MAX_LOG_LINES) {
        final lines = text?.readLines()?.findAll { !it.isBlank() }
        if( !lines )
            return null
        // redact whole lines, since a trimmed URL can't be recognised
        final result = lines.takeRight(maxLines).collect { redactUrls(it.stripTrailing()) }.join('\n')
        return result.size() > MAX_LOG_CHARS
            ? '...' + result.substring(result.size() - MAX_LOG_CHARS)
            : result
    }

    /**
     * Removes user names, passwords and query strings, since the latter hold the
     * signature of a presigned URL. Servers may log a query string without the host.
     */
    static private String redactUrls(String line) {
        return line
            .replaceAll(/(?i)\b((?:https?|ftp):\/\/)[^\s\/@]+@/, '$1<redacted>@')
            .replaceAll(/(:\/\/[^\s?'"<>]+)\?[^\s'"<>]+/, '$1?<redacted>')
            .replaceAll(/\?[^\s'"<>=]+=[^\s'"<>]*/, '?<redacted>')
    }

    @Override
    void kill() {
        if( requestId ) {
            log.info "Cancelling TES task: $requestId"
            try {
                client.cancelTask(requestId)
            }
            catch( Exception e ) {
                log.warn "Failed to cancel TES task: $requestId -- ${e.message}"
            }
        }
        else {
            log.trace "[TES] Invalid kill request -- missing requestId"
        }
    }

    /**
     * Required implementation for Nextflow 25.10+ TaskHandler interface.
     * This simply calls the existing kill() logic.
     */
    void killTask() {
        kill()
    }

    @Override
    void submit() {

        // create task wrapper
        String remoteBinDir = executor.getRemoteBinDir()
        final bash = newTesBashBuilder(task, remoteBinDir)
        bash.build()

        final body = newTesTask()

        try{
            // submit the task
            final task = client.createTask(body)
            requestId = task.id
        }
        catch( ApiException e ) {
            log.error "Failed to submit task `${body.name}` to TES endpoint `${executor.getEndpoint()}` -- ${e.responseBody}"
            throw e
        }
        log.info("[TES] Created task with ID: $requestId, name: ${body.name}")
        status = TaskStatus.SUBMITTED
    }

    protected TesBashBuilder newTesBashBuilder(TaskRun task, String remoteBinDir) {
        final builder = new TesBashBuilder(task, remoteBinDir)
        builder.headerScript = getHeaderScript()
        return builder
    }

    private String getHeaderScript() {
        String result = "NXF_CHDIR=${Escape.path(WORK_DIR)}"
        // the env file is only written when the task script succeeds, and the
        // trace file only when the wrapper gets to launch it: create them upfront
        // because TES servers may reject tasks with missing outputs, which would
        // hide the exit status of the script. Nextflow reads an empty trace file
        // as a record without metrics (TraceRecord.parseTraceFile)
        if( hasEnvFile() )
            result += "\ntouch ${Escape.path("${WORK_DIR}/${TaskRun.CMD_ENV}")}"
        if( hasTraceFile() )
            result += "\ntouch ${Escape.path("${WORK_DIR}/${TaskRun.CMD_TRACE}")}"
        return result
    }

    /**
     * @return {@code true} if the task has `env` or `eval` outputs, which Nextflow
     *      reads from the `.command.env` file
     */
    private boolean hasEnvFile() {
        return task.getOutputEnvNames() || task.getOutputEvals()
    }

    /**
     * @return {@code true} if the task wrapper collects the task metrics, which
     *      Nextflow reads from the `.command.trace` file. The wrapper only creates
     *      this file when it launches the task script
     */
    private boolean hasTraceFile() {
        return task.processor?.session?.statsEnabled
    }

    protected TesTask newTesTask() {
        if( !task.container )
            throw new ProcessUnrecoverableException("Process `${task.lazyName()}` failed because the container image was not specified")

        final exec = new TesExecutorModel()
        exec.command = List.of('bash', '-o', 'pipefail', '-c', "bash ${WORK_DIR}/${TaskRun.CMD_RUN} 2>&1 | tee ${WORK_DIR}/${TaskRun.CMD_LOG}".toString())
        exec.image = task.container
        exec.workdir = WORK_DIR

        final body = new TesTask()

        // add task control files
        body.addInputsItem(inItem(scriptFile))
        body.addInputsItem(inItem(wrapperFile))

        for( Path path : executor.getRemoteBinFiles() )
            body.addInputsItem(inItemFromBin(path))

        // add task input files
        if( inputFile.exists() )
            body.addInputsItem(inItem(inputFile))

        task.getInputFilesMap().each { String name, Path path ->
            body.addInputsItem(inItem(path, name))
        }

        // add the task output files
        body.addOutputsItem(outItem(outputFile.name, 'FILE'))
        body.addOutputsItem(outItem(errorFile.name, 'FILE'))
        body.addOutputsItem(outItem(logFile.name, 'FILE'))
        body.addOutputsItem(outItem(exitFile.name, 'FILE'))
        if( hasEnvFile() )
            body.addOutputsItem(outItem(TaskRun.CMD_ENV, 'FILE'))
        if( hasTraceFile() )
            body.addOutputsItem(outItem(traceFile.name, 'FILE'))

        // set requested resources
        body.setResources(getResources(task.config))

        // the declared outputs go to the task's target directory: its storeDir
        // when it has one, where Nextflow then looks for them, else its work dir
        final targetDir = task.targetDir ?: task.workDir
        for( final param : task.getOutputsByType(FileOutParam).keySet() ) {
            // without a declared type, the output may be a file or a directory
            final type = param.type == 'dir'
                ? 'DIRECTORY'
                : param.type == 'file' || isAzureWorkDir() ? 'FILE' : null
            for( final pattern : param.getFilePatterns(task.context, task.workDir) )
                addOutputItems(body, pattern, type, param.glob, param.optional || param.arity?.min == 0, targetDir)
        }

        body.setName(task.getName())
        body.setTags(getTags())

        // add the executor
        body.executors = List.of(exec)

        return body
    }

    /**
     * TES task tags: the global `tes.tags` config merged with the process
     * `resourceLabels` directive. Process-level labels take precedence.
     *
     * @return the merged tags, or {@code null} when there are none
     */
    protected Map<String,String> getTags() {
        final Map<String,String> result = new LinkedHashMap<>()
        final globalTags = executor.getTags()
        if( globalTags )
            result.putAll(globalTags)
        // label values may be any type (e.g. numbers): convert them explicitly
        final Map labels = task.config?.getResourceLabels()
        if( labels ) {
            for( Map.Entry entry : (Set<Map.Entry>) labels.entrySet() ) {
                final value = entry.value
                result.put(String.valueOf(entry.key), value != null ? value.toString() : null)
            }
        }
        return result ?: null
    }

    /**
     * Expose the TES task ID as the trace `native_id`, so that downstream
     * tools (e.g. WES implementations building TaskLog entries) can map
     * Nextflow tasks to TES tasks.
     */
    @Override
    TraceRecord getTraceRecord() {
        final result = super.getTraceRecord()
        if( requestId )
            result.put('native_id', requestId)
        return result
    }

    private TesResources getResources(TaskConfig config) {
        final res = new TesResources()
            .cpuCores(config.getCpus())
            .ramGb(toGiga(config.getMemory()))
            .diskGb(config.getDisk()?.toGiga())
            .preemptible(toBoolean(getResourceOption(config, 'preemptible')))
            .zones(getZones(config))
            .backendParameters(getBackendParameters(config))
        // the model's default is `false`: keep it when the option isn't set
        final strict = toBoolean(getResourceOption(config, 'backendParametersStrict'))
        if( strict != null )
            res.backendParametersStrict(strict)
        log.trace("[TES] Adding resource request: $res")
        return res
    }

    /**
     * The value of a TES resource option for this task: that of the process,
     * e.g. `ext.tesPreemptible`, or else the run-wide one, e.g. `tes.preemptible`
     */
    private Object getResourceOption(TaskConfig config, String name) {
        final value = getProcessOption(config, name)
        return value != null ? value : executor.getResourceOption(name)
    }

    private Object getProcessOption(TaskConfig config, String name) {
        return (config.get('ext') as Map)?.get('tes' + name.capitalize())
    }

    private List<String> getZones(TaskConfig config) {
        final value = getResourceOption(config, 'zones')
        final List<String> result = []
        for( Object zone : (value instanceof Collection ? (Collection)value : [value]) ) {
            if( zone )
                result.add(zone.toString())
        }
        return result ?: null
    }

    /**
     * The backend parameters of the process merged over the run-wide ones. The
     * TES spec has keys case insensitive, and servers such as Funnel reject a
     * task with twice the same one, so `VM_SIZE` replaces `vm_size`. A
     * {@code null} value removes a run-wide parameter.
     */
    private Map<String,String> getBackendParameters(TaskConfig config) {
        final result = new TreeMap<String,String>(String.CASE_INSENSITIVE_ORDER)
        for( Object params : [executor.getResourceOption('backendParameters'), getProcessOption(config, 'backendParameters')] ) {
            for( Map.Entry entry : (Set<Map.Entry>) ((params ?: [:]) as Map).entrySet() ) {
                final key = entry.key.toString()
                // Nextflow leaves it to us to evaluate the closures in a map
                final value = entry.value instanceof Closure ? ((Closure)entry.value).call() : entry.value
                result.remove(key)
                if( value != null )
                    result.put(key, value.toString())
            }
        }
        return result ?: null
    }

    private Boolean toBoolean(Object value) {
        // via a string, because e.g. an environment variable set to 'false' is true in Groovy
        return value != null ? Boolean.valueOf(value.toString()) : null
    }

    private Double toGiga(MemoryUnit size) {
        // 1073741824 = 1GB
        return size != null ? ((double)size.bytes)/1073741824 : null
    }

    private TesInput inItem(Path realPath, String fileName = null) {
        final result = new TesInput()
        result.url = realPath.toUriString()
        result.path = fileName ? "$WORK_DIR/$fileName" : "$WORK_DIR/${realPath.getName()}"
        result.type = realPath.isDirectory() ? 'DIRECTORY' : 'FILE'

        result.url = toTesUrl(result.url)

        log.trace "[TES] Adding INPUT file: $result"
        return result
    }

    private TesInput inItemFromBin(Path realPath) {
        final result = new TesInput()
        result.url = realPath.toUriString()
        result.path = realPath.toString()
        result.type = 'FILE'

        result.url = toTesUrl(result.url)

        log.trace "[TES] Adding INPUT file: $result"
        return result
    }

    /**
     * Declare the TES outputs for a process output path: one for each
     * alternative if it is a glob with brace groups, otherwise a single one.
     *
     * A file name that may be missing, i.e. that of an optional output or one of
     * several alternatives, is declared as a wildcard, because TES servers may
     * fail a task whose output file is missing, but not one whose wildcard
     * matches nothing. Nextflow checks for missing outputs itself.
     *
     * A directory, and the first directory of a path, are declared as wildcards
     * too, because TES servers create the directories of an output before the
     * task runs, up to the first wildcard, and the task script then fails to
     * create them with `mkdir`.
     *
     * An output without a type may be a file or a directory. It is sent without a
     * type, because servers may refuse a directory declared as `FILE`, and as a
     * wildcard, because TESK takes a plain path without a type for a `FILE`.
     */
    private void addOutputItems(TesTask body, String pattern, String type, boolean glob, boolean optional, Path targetDir) {
        if( glob && pattern.contains('**') )
            log.warn1("[TES] Output glob `$pattern` of process `${task.lazyName()}` uses `**`, which TES doesn't support -- files in subdirectories may be missing")
        final paths = glob ? GlobPattern.toPosix(pattern) : [(pattern): false]
        final mayBeMissing = optional || paths.size() > 1
        for( final entry : paths.entrySet() ) {
            if( entry.value )
                body.addOutputsItem(outItem(canBeWildcard(entry.key) ? GlobPattern.toWildcardRoot(entry.key) : entry.key, type, true, targetDir))
            else if( canBeWildcard(entry.key) && (mayBeMissing || type != 'FILE' || entry.key.contains('/')) )
                body.addOutputsItem(outItem(GlobPattern.toWildcard(entry.key), type, true, targetDir))
            else
                body.addOutputsItem(outItem(entry.key, type, false, targetDir))
        }
    }

    /**
     * Whether a file name can be declared as a wildcard that only matches it:
     * not `.`, and not for TES on Azure, which only supports `*` and `?`
     */
    private boolean canBeWildcard(String name) {
        return !isAzureWorkDir() && !(name ==~ /[.\/]+/)
    }

    private boolean isAzureWorkDir() {
        return fixTesAzureLocalPath(task.workDir.toUriString()).startsWith('az://')
    }

    private TesOutput outItem( String fileName, String type = null, boolean wildcard = false, Path targetDir = task.workDir ) {
        final result = new TesOutput()
        if( wildcard || fileName.contains('*') || fileName.contains('?') ) {
            result.path = "$WORK_DIR/$fileName"
            result.pathPrefix = WORK_DIR
            result.url = targetDir.toUriString()
        }
        else {
            result.path = "$WORK_DIR/$fileName"
            result.url = targetDir.resolve(fileName).toUriString()
        }
        if( type != null )
            result.type = type

        result.url = toTesUrl(result.url)

        log.trace "[TES] Adding OUTPUT file: $result"
        return result
    }

    /**
     * The URL of a file for the TES server: a path on a shared filesystem
     * becomes a `file://` URL, as the TES spec has it, since not every server
     * takes a bare path. It isn't percent-encoded, because servers such as
     * Funnel only strip the scheme.
     */
    private String toTesUrl(String url) {
        final result = fixTesAzureLocalPath(url)
        return result.startsWith('/') ? "file://$result" : result
    }

    /**
     * Fix paths for TES Azure by normalizing to canonical AZ path format:
     *
     *   az://<storage-account>/<blob>/<path>  →  az://<storage-account>/<blob>/<path>
     *   az://<blob>/<path>                    →  az://<configured-storage-account>/<blob>/<path>
     *
     * Also handles local filesystem paths when a cloud bucket dir is
     * configured (i.e. the work dir is Azure but the file object resolved
     * to a local cache path). In that case, the local path is rebased onto
     * the Azure bucket path:
     *
     *   <localWorkDir>/<rel>  →  az://<storage-account>/<blob>/<bucketRelPath>/<rel>
     *
     * @param url
     */
    private String fixTesAzureLocalPath(String url) {
        // Case 1: az:// URI — normalize to canonical az://storageAccount/container/path
        if( url.startsWith('az://') ) {
            final withoutScheme = url.substring('az://'.length())
            final parts = withoutScheme.split('/').findAll { it }
            final storageAccount = executor.getAzureStorageAccount()

            // Canonical form: az://storageAccount/container/blob/path
            if( parts.size() >= 3 && storageAccount && parts[0] == storageAccount )
                return "az://${parts.join('/')}"

            // If no configured account is available, preserve explicit az:// segments as-is
            if( parts.size() >= 3 && !storageAccount )
                return "az://${parts.join('/')}"

            // Legacy form: az://container/blob/path
            if( storageAccount )
                return "az://${storageAccount}/${withoutScheme}".replaceAll('/+$', '')
            return url
        }

        // Case 2: local file path — try to map through the bucket dir if available
        if( url.contains('://') )
            return url   // some other URI scheme; leave untouched

        final storageAccount = executor.getAzureStorageAccount()
        if( !storageAccount )
            return url

        // Requires session.bucketDir pointing to an Azure path (set via -w az://...)
        final mapping = executor.getAzureWorkDirMapping()
        if( !mapping )
            return url

        final String localBase = mapping.localBase
        if( !url.startsWith(localBase) )
            return url

        // Parse az://<blob>/<bucketRelPath>
        final String azureUri = mapping.azureUri
        final withoutScheme = azureUri.substring('az://'.length())
        final slashIdx = withoutScheme.indexOf('/')
        final blob = slashIdx >= 0 ? withoutScheme.substring(0, slashIdx) : withoutScheme
        final bucketRelPath = slashIdx >= 0 ? withoutScheme.substring(slashIdx + 1) : ''

        // e.g. localBase=/Users/.../work, url=/Users/.../work/3a/abc/.command.sh
        final relPath = url.substring(localBase.length()).replaceAll('^/', '')
        final fullPath = bucketRelPath ? "${bucketRelPath}/${relPath}" : relPath
        return "az://${storageAccount}/${blob}/${fullPath}".replaceAll('/+$', '')
    }

    /**
     * Normalize all input/output URLs in a TesTask to canonical az:// format.
     * This ensures consistent URL handling when TES service returns mixed path-style and az:// URLs.
     */
    private void normalizeTaskUrls(TesTask task) {
        if( !task )
            return

        // Normalize input URLs
        if( task.inputs ) {
            task.inputs.each { input ->
                if( input?.url ) {
                    input.url = AzureBlobUrlNormalizer.normalizeToAzurePath(input.url)
                }
            }
        }

        // Normalize output URLs
        if( task.outputs ) {
            task.outputs.each { output ->
                if( output?.url ) {
                    output.url = AzureBlobUrlNormalizer.normalizeToAzurePath(output.url)
                }
            }
        }
    }

}
