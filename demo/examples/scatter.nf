// Scatter and gather: the DRS object is split into its sequences, each is
// counted in a TES task of its own, side by side, and one more task merges the
// counts into a new DRS object.
//
// Run it again with -resume: Nextflow has every result already, and sends nothing.
params.input  = 'drs://localhost:5000/inputs/sequences.fa'
params.outdir = '/home/user/drs/results'

process COUNT {
  tag "${fasta.baseName}"
  input:  path fasta
  output: path "${fasta.baseName}.tsv"
  script:
  """
  awk -v OFS='\\t' '/^>/ { id = substr(\$1, 2); next } { n += length(\$0) } END { print id, n }' ${fasta} > ${fasta.baseName}.tsv
  """
}

process MERGE {
  publishDir params.outdir, mode: 'copy'
  input:  path tables
  output: path 'lengths.tsv'
  script: "sort ${tables} > lengths.tsv"
}

workflow {
  Channel.of(file(params.input)).splitFasta(by: 1, file: true) | COUNT | collect | MERGE | view { it.text.trim() }
}
