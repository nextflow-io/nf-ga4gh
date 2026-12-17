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
 *   GLOB        declares outputs with `{a,b}` alternatives, which POSIX (and
 *               so TES) lacks; the plugin sends one TES output per alternative.
 *               (`[...]` is left out: Funnel v0.11.8 only expands `*`.)
 *   GLOB_CHECK  reads GLOB's outputs and checks exactly the expected files
 *               were collected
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

process GLOB {
    tag 'glob'

    output:
    path '*{1,2}.txt'
    path '{x,y}.txt'

    script:
    """
    touch a1.txt a2.txt x.txt y.txt
    # files that must not match
    touch a3.txt z.txt
    """
}

process GLOB_CHECK {
    tag 'glob-check'

    input:
    path braces
    path alternatives

    output:
    stdout

    script:
    """
    got="\$(ls ${braces} ${alternatives} | sort | tr '\\n' ' ')"
    echo "collected: \$got"
    [ "\$got" = 'a1.txt a2.txt x.txt y.txt ' ]
    """
}

workflow {
    SUCCESS()
    CONSUME(SUCCESS.out).view { "CONSUME: ${it.trim()}" }
    EXIT_CODE()
    RETRY().view { "RETRY: ${it.trim()}" }
    GLOB()
    GLOB_CHECK(GLOB.out[0], GLOB.out[1]).view { "GLOB_CHECK: ${it.trim()}" }
}
