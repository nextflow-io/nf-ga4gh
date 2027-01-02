// Controlled access: this DRS object only opens for a GA4GH Passport, a signed token
// that says what its holder may use. The patients in it are made up.
//
// Without a Passport the server refuses, and the run fails, as it should. This gets
// one, and then it works:
//
//   curl -s localhost:5000/passport > ~/.passport
//
// The machine's Nextflow config gives what is in ~/.passport to nf-ga4gh:
//
//   drs.hosts.'localhost:5000'.passport = <the text of ~/.passport>
params.input = 'drs://localhost:5000/controlled/variants.tsv'

process PATIENTS_PER_GENE {
  input:  path variants
  output: stdout
  script:
  """
  awk -F '\\t' 'NR > 1 { n[\$2]++ } END { for (gene in n) print gene, n[gene], "patients" }' ${variants} | sort
  """
}

workflow {
  PATIENTS_PER_GENE(file(params.input)).view { it.trim() }

  workflow.onError {
    println """
      Refused, as it should be: this file needs a GA4GH Passport.
      Get one and run it again:

      curl -s localhost:5000/passport > ~/.passport && nextflow run passport.nf
      """.stripIndent()
  }
}
