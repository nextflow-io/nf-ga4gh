/*
 * Publishes files, which the plugin registers with a DRS server (see
 * nextflow.config), or with --index reads them back by their drs:// URIs.
 */

params.index = null

process MAKE {
    publishDir params.outdir, mode: 'copy'

    output:
    path 'greeting.txt'
    path 'counts'

    script:
    """
    echo 'hello from DRS' > greeting.txt
    mkdir -p counts/more
    echo 1 > counts/one.txt
    echo 2 > counts/more/two.txt
    echo 'not registered' > counts/run.log
    """
}

process READ {
    input:
    tuple val(file), path(object, name: 'object')

    output:
    stdout

    script:
    """
    echo "\$(basename ${file}): \$(cat object)"
    """
}

workflow {
    if( params.index )
        READ(channel.fromPath(params.index).splitCsv(header: true, sep: '\t').map { row -> tuple(row.file, file(row.drs_uri)) })
            .view { line -> line.trim() }
    else
        MAKE()
}
