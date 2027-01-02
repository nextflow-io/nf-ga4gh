/*
 * TES conformance pipeline for the nf-ga4gh plugin.
 *
 * Runs a small, deterministic set of tasks against a real TES server and
 * leaves behind a trace file (see nextflow.config) that `verify.py` checks
 * against the TES server's own view of each task:
 *
 *   SUCCESS     exits 0; carries `resourceLabels` that must show up as TES tags
 *   CONSUME     reads SUCCESS's output, proving outputs and inputs are staged
 *   EXIT_CODE   exits with a specific non-zero code (42) that must be
 *               reported back exactly, not collapsed to 1
 *   RETRY       fails twice (exit 7) and succeeds on its third attempt, so
 *               Nextflow must see three distinct TES tasks with the right
 *               exit status for each
 *   BRACE       declares its outputs with a brace group, which TES doesn't
 *               support; Nextflow must still find both files
 *   OPTIONAL    doesn't write an optional output, nor one alternative of a
 *               brace group; neither may fail the task
 *   DIRECTORY   creates the directories of its outputs with `mkdir`, which
 *               fails if the server created them before the task ran
 *   UNDECLARED  has a file and a directory as outputs without saying which is
 *               which, as most pipelines do; both must come back
 *   STORE       has a `storeDir`, so its outputs must land there, where
 *               Nextflow looks for them, and a second run would skip it
 *
 * Every task's TES task ID is recorded as `native_id` in the trace.
 */

process SUCCESS {
    tag 'success'
    resourceLabels nf_ga4gh_test: 'success', cost: 42

    output:
    path 'greeting.txt'

    script:
    """
    echo 'hello from TES' > greeting.txt
    """
}

process CONSUME {
    tag 'consume'

    input:
    path greeting

    output:
    stdout

    script:
    """
    grep -q 'hello from TES' ${greeting}
    cat ${greeting}
    """
}

process EXIT_CODE {
    tag 'exit-code'
    errorStrategy 'ignore'

    script:
    """
    echo 'failing on purpose with exit code 42' >&2
    exit 42
    """
}

process RETRY {
    tag 'retry'
    errorStrategy { task.attempt < 3 ? 'retry' : 'terminate' }
    maxRetries 2

    output:
    stdout

    script:
    """
    if [ ${task.attempt} -lt 3 ]; then
        echo 'attempt ${task.attempt}: failing on purpose with exit code 7' >&2
        exit 7
    fi
    echo 'attempt ${task.attempt}: success'
    """
}

process BRACE {
    tag 'brace'

    output:
    path '*{1,2}.txt'

    script:
    """
    touch a1.txt a2.txt a3.txt
    """
}

process OPTIONAL {
    tag 'optional'

    output:
    path 'missing.txt', optional: true, emit: missing
    path '{x,y}.txt', emit: found

    script:
    """
    touch x.txt
    """
}

process DIRECTORY {
    tag 'directory'

    output:
    path 'chunks/*.txt', emit: chunks
    path 'stats/count', emit: count
    path 'results', type: 'dir', emit: results

    script:
    """
    mkdir chunks stats results
    touch chunks/a.txt chunks/b.txt stats/count results/c.txt
    """
}

process UNDECLARED {
    tag 'undeclared'

    output:
    path 'index', emit: index
    path 'log.txt', emit: log

    script:
    """
    mkdir -p index/sub
    echo a > index/a.txt
    echo b > index/sub/b.txt
    echo done > log.txt
    """
}

process STORE {
    tag 'store'
    // next to the work directory, so S3-backed servers can write it (as a URI:
    // an S3 path's string has no s3:// scheme); one per run, so a rerun
    // doesn't skip the task
    storeDir "${workflow.workDir.toUriString()}/store/${workflow.runName}"

    output:
    path 'stored.txt'
    path 'part.*.txt'

    script:
    """
    echo 'stored by TES' > stored.txt
    echo a > part.1.txt
    echo b > part.2.txt
    """
}

workflow {
    SUCCESS()
    CONSUME(SUCCESS.out).view { "CONSUME: ${it.trim()}" }
    EXIT_CODE()
    RETRY().view { "RETRY: ${it.trim()}" }
    BRACE().view { files ->
        assert files*.name.sort() == ['a1.txt', 'a2.txt']
        "BRACE: ${files*.name.sort().join(' ')}"
    }
    OPTIONAL()
    OPTIONAL.out.missing.view { file -> assert false : "unexpected output: $file" }
    OPTIONAL.out.found.view { file ->
        assert file.name == 'x.txt'
        "OPTIONAL: ${file.name}"
    }
    DIRECTORY()
    DIRECTORY.out.chunks.view { files ->
        assert files*.name.sort() == ['a.txt', 'b.txt']
        "DIRECTORY: ${files*.name.sort().join(' ')}"
    }
    DIRECTORY.out.count.view { file -> "DIRECTORY: ${file.name}" }
    DIRECTORY.out.results.view { dir ->
        assert dir.list() as List == ['c.txt']
        "DIRECTORY: ${dir.name}"
    }
    UNDECLARED()
    UNDECLARED.out.index.view { dir ->
        assert dir.isDirectory()
        assert dir.resolve('a.txt').text == 'a\n' && dir.resolve('sub/b.txt').text == 'b\n'
        "UNDECLARED: ${dir.name}"
    }
    UNDECLARED.out.log.view { file ->
        assert file.text == 'done\n'
        "UNDECLARED: ${file.name}"
    }
    STORE()
    STORE.out[0].view { "STORE: ${it.text.trim()} in ${it.parent}" }
    STORE.out[1].view { "STORE: ${it*.name}" }
}
