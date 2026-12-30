// Real data, from a real DRS server: the mutations of one lung tumour, from The
// Cancer Genome Atlas. nf-ga4gh asks the US National Cancer Institute's server for
// it. It is open to everyone, so there is nothing to sign in to.
params.input = 'drs://nci-crdc.datacommons.io/32b9c4d4-be15-4693-9881-fcb35c781264'

process MUTATIONS {
  input:  path 'mutations.maf.gz'
  output: stdout
  // how many there are of each kind
  script:
  """
  gzip -dc mutations.maf.gz | grep -v '^#' | tail -n +2 | cut -f 9 | sort | uniq -c | sort -rn
  """
}

workflow { MUTATIONS(Channel.of(file(params.input))).view() }
