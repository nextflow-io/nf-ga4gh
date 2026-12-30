// A public link: the genome of SARS-CoV-2, from nf-core's test data on GitHub.
// The machine asks the page for it, over http://, and the page gets it over https://.
// It can do so for these too:
//   http://1000genomes.s3.amazonaws.com/
//   http://ftp.sra.ebi.ac.uk/
//   http://hgdownload.soe.ucsc.edu/
params.input = 'http://raw.githubusercontent.com/nf-core/test-datasets/modules/data/genomics/sarscov2/genome/genome.fasta'

process GC_CONTENT {
  input:  path fasta
  output: stdout
  script:
  """
  grep -v '>' ${fasta} | tr -d '\\n' | awk '{ n = length(\$0); gc = gsub(/[GC]/, ""); printf "%d bases, %.1f%% GC", n, 100 * gc / n }'
  """
}

workflow { GC_CONTENT(Channel.of(file(params.input))).view() }
