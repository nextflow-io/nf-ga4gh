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
import nextflow.processor.TaskBean

import static nextflow.processor.TaskStatus.COMPLETED
import static nextflow.processor.TaskStatus.RUNNING

import java.nio.file.Path

import groovy.transform.CompileStatic
import groovy.util.logging.Slf4j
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

    final List<TesState> COMPLETE_STATUSES = [TesState.COMPLETE, TesState.EXECUTOR_ERROR, TesState.SYSTEM_ERROR, TesState.CANCELED]

    final List<TesState> STARTED_STATUSES = [TesState.INITIALIZING, TesState.RUNNING, TesState.PAUSED] + COMPLETE_STATUSES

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

    /** only for testing purpose -- do not use */
    protected TesTaskHandler() {}

    TesTaskHandler(TaskRun task, TesExecutor executor) {
        super(task)
        this.executor = executor
        this.client = executor.getClient()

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

    @Override
    boolean checkIfRunning() {

        if( requestId && isSubmitted() ) {
            final response = client.getTask(requestId, null)
            final started = response.state in STARTED_STATUSES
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

        final response = client.getTask(requestId, null)
        normalizeTaskUrls(response)
        if( response.state in COMPLETE_STATUSES ) {
            // finalize the task
            log.trace "[TES] Task completed > $task.name"
            task.exitStatus = readExitStatus()
            task.stdout = outputFile
            task.stderr = errorFile
            status = COMPLETED
            return true
        }

        return false
    }

    private int readExitStatus() {
        try {
            TesTask tesTask = client.getTask(requestId, 'FULL')
            normalizeTaskUrls(tesTask)
            if (tesTask.state == TesState.COMPLETE) {
                return 0
            }

            // TES servers may retry a task: per the spec the *last* TesTaskLog is
            // authoritative, and within it the last executor log is the one that ran last
            final TesTaskLog tesTaskLog = tesTask.logs ? tesTask.logs.last() : null
            final TesExecutorLog tesExecutorLog = tesTaskLog?.logs ? tesTaskLog.logs.last() : null
            log.warn "[TES] Task [id: $requestId, name: $task.name] failed with status `${tesTask.state}`.\nPlease look at the TES task logs for more details:"
            if (tesTask.state == TesState.EXECUTOR_ERROR && tesExecutorLog?.exitCode != null) {
                log.warn "${tesExecutorLog}"
                return tesExecutorLog.exitCode
            } else {
                log.warn "${tesTaskLog}.\nDefaulting exit_code to 1."
                return 1
            }
        }
        catch( Exception e ) {
            log.trace "[TES] Cannot read exitstatus for task: `$task.name` | ${e.message}"
            return Integer.MAX_VALUE
        }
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
        builder.headerScript = "NXF_CHDIR=${Escape.path(WORK_DIR)}"
        return builder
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

        // set requested resources
        body.setResources(getResources(task.config))

        for( final param : task.getOutputsByType(FileOutParam).keySet() ) {
            final type = param.type == 'dir'
                ? 'DIRECTORY'
                : 'FILE'
            for( final pattern : param.getFilePatterns(task.context, task.workDir) ) {
                // TES only supports POSIX wildcards, so expand Nextflow's
                // `{a,b}` alternatives into one TES output each
                for( final expanded : expandBraces(pattern) )
                    body.addOutputsItem(outItem(expanded, type))
            }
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
        log.trace("[TES] Adding resource request: $res")
        // @TODO preemptible
        // @TODO zones
        return res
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

        // fix local path for TES Azure
        result.url = fixTesAzureLocalPath(result.url)

        log.trace "[TES] Adding INPUT file: $result"
        return result
    }

    private TesInput inItemFromBin(Path realPath) {
        final result = new TesInput()
        result.url = realPath.toUriString()
        result.path = realPath.toString()
        result.type = 'FILE'

        // fix local path for TES Azure
        result.url = fixTesAzureLocalPath(result.url)

        log.trace "[TES] Adding INPUT file: $result"
        return result
    }

    private TesOutput outItem( String fileName, String type = null ) {
        final result = new TesOutput()
        if( isWildcard(fileName) ) {
            if( fileName.contains('**') )
                log.warn "[TES] Output pattern `$fileName` uses `**`, which TES (POSIX) treats as `*`: it does not match across directories"
            result.path = "$WORK_DIR/$fileName"
            result.pathPrefix = WORK_DIR
            result.url = task.workDir.toUriString()
        }
        else {
            result.path = "$WORK_DIR/$fileName"
            result.url = task.workDir.resolve(fileName).toUriString()
        }
        if( type != null )
            result.type = type

        // fix local path for TES Azure
        result.url = fixTesAzureLocalPath(result.url)

        log.trace "[TES] Adding OUTPUT file: $result"
        return result
    }

    /**
     * Whether a TES output path contains a POSIX wildcard (`*`, `?` or a
     * `[...]` bracket expression), in which case TES requires `path_prefix`.
     *
     * See https://pubs.opengroup.org/onlinepubs/9699919799/utilities/V3_chap02.html#tag_18_13
     */
    static protected boolean isWildcard(String path) {
        return path.contains('*') || path.contains('?') || path.contains('[')
    }

    /**
     * Expand `{a,b}` alternatives in a Nextflow glob into the patterns they
     * stand for, since TES only supports POSIX wildcards, which have no braces:
     *
     *   *{1,2}.txt    →  *1.txt, *2.txt
     *   {a,b{c,d}}.x  →  a.x, bc.x, bd.x
     *   {a,b}_{1,2}   →  a_1, a_2, b_1, b_2
     *
     * Braces and commas escaped with a backslash are kept as they are, and so
     * is a pattern whose braces are unbalanced. Duplicates and empty patterns
     * (e.g. from `{a,,b}`) are removed.
     */
    static protected List<String> expandBraces(String pattern) {
        final result = new LinkedHashSet<String>()
        expandBraces0(pattern, result)
        result.remove('')
        return new ArrayList<String>(result)
    }

    static private void expandBraces0(String pattern, Set<String> result) {
        final open = findUnescaped(pattern, '{' as char, 0)
        if( open < 0 ) {
            result.add(pattern)
            return
        }

        // find the matching `}` and the top-level commas in between
        final commas = new ArrayList<Integer>()
        int depth = 0
        int close = -1
        for( int i = open; i < pattern.length(); i++ ) {
            final c = pattern.charAt(i)
            if( c == '\\' as char ) {
                i++
                continue
            }
            if( c == '{' as char )
                depth++
            else if( c == '}' as char && --depth == 0 ) {
                close = i
                break
            }
            else if( c == ',' as char && depth == 1 )
                commas.add(i)
        }
        if( close < 0 ) {
            result.add(pattern)
            return
        }

        final prefix = pattern.substring(0, open)
        final suffix = pattern.substring(close + 1)
        int start = open + 1
        for( final end : commas + [close] ) {
            expandBraces0(prefix + pattern.substring(start, end) + suffix, result)
            start = end + 1
        }
    }

    static private int findUnescaped(String str, char ch, int from) {
        for( int i = from; i < str.length(); i++ ) {
            final c = str.charAt(i)
            if( c == '\\' as char )
                i++
            else if( c == ch )
                return i
        }
        return -1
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
