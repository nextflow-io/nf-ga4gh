/*
 * Reads one file from a DRS server and checks it against its checksum. run.sh
 * does this for each of the public servers in servers.csv.
 */
process READ {
    input:
    path file, name: 'file'

    script:
    """
    echo "$params.md5  file" | md5sum --check
    """
}

workflow {
    READ(file(params.uri))
}
