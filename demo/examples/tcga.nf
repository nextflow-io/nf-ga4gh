// Real data, from a real DRS server: four lung tumours, from The Cancer Genome Atlas.
// Which mutations do they have in four genes that matter in lung cancer?
//
// nf-ga4gh asks the US National Cancer Institute's server for the files, which are open
// to everyone. There is a TES task for each tumour, and one for the table, which is
// published as a new DRS object. The tumours were picked to show this: it isn't a study.
params.genes   = 'EGFR KRAS TP53 STK11' // try others: BRAF, MET, RBM10, LRP1B
params.outdir  = '/home/user/drs/results'
params.tumours = [
  '085615ac-a63a-4092-81c6-7763dfc548a0',
  '06c8f74d-21ff-43ff-b921-a364f8010b42',
  '29eb1aa5-1358-43cd-a53a-8cad3837e688',
  '28b17e7d-8b8b-42c4-acc7-9397f52c1773',
]

process TUMOUR {
  input:  path maf
  output: path "${maf}.row"
  // the tumour's name, and how each gene's protein is changed, or -
  script:
  """
  gzip -dc ${maf} | awk -F '\\t' -v genes='${params.genes}' '
    /^#/ || \$1 == "Hugo_Symbol" || \$9 == "Silent" { next }
    { name = substr(\$16, 1, 12) }
    \$37 ~ /^p\\./ { c = substr(\$37, 3); found[\$1] = found[\$1] ? found[\$1] "," c : c }
    END {
      printf "%-13s", name
      n = split(genes, g, " ")
      for (i = 1; i <= n; i++) printf " %-6s", found[g[i]] ? found[g[i]] : "-"
      print ""
    }' > ${maf}.row
  """
}

process TABLE {
  publishDir params.outdir, mode: 'copy'
  input:  path rows
  output: path 'lung-tumours.txt'
  script:
  """
  { printf '%-13s' TUMOUR; printf ' %-6s' ${params.genes}; echo; sort ${rows}; } > lung-tumours.txt
  """
}

workflow {
  TUMOUR(Channel.fromList(params.tumours).map { file("drs://nci-crdc.datacommons.io/$it") })
  TABLE(TUMOUR.out.collect())
    .view { "${it.text}\npublished as drs://localhost:5000/results/${it.name}" }
}
