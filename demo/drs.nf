// The demo's DRS workflow: its input is a DRS object, and so is its output.
//
// Nextflow resolves the drs:// URI with nf-ga4gh (two hops: the object, then
// its access URL), copies the bytes into the work directory and hands the TES
// task a local file. The result goes to a folder the DRS server serves, so it
// is a DRS object as soon as it is published.
params.input  = 'drs://localhost:5000/inputs/sequences.fa'
params.outdir = '/home/user/drs/results'

process GC_CONTENT {
  publishDir params.outdir, mode: 'copy'

  input:
  path fasta

  output:
  path "${fasta.baseName}.gc.tsv"

  // one line per sequence: its name, length and GC content
  script:
  """
  awk -v OFS='\\t' '
    /^>/ { if (id) print id, n, sprintf("%.1f%%", 100 * gc / n); id = substr(\$1, 2); n = gc = 0; next }
    { n += length(\$0); gc += gsub(/[GCgc]/, "") }
    END { if (id) print id, n, sprintf("%.1f%%", 100 * gc / n) }
  ' ${fasta} > ${fasta.baseName}.gc.tsv
  """
}

workflow {
  GC_CONTENT(Channel.of(file(params.input)))
    .view { "published as drs://localhost:5000/results/${it.name}" }
}
