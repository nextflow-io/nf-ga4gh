// The TES compatibility matrix: its data, and what draws it.
//
// Where each project's facts were read: its repository, the commit, and its date.
// To update a project, read its code again, and change its commit and its cells together.
//
// A cell is [kind, note, file]: t is tested in the project's CI, y is in its code or
// docs, p is partly, v is passed on to a server behind it, n is not found. The file
// is in the project's repository at that commit, or a whole address.
const SERVERS={
  F:['Funnel','calypr/funnel','0566354','30 Nov 2026'],
  T:['TESK','elixir-cloud-aai/TESK','b4e8f41','26 Dec 2026'],
  P:['Poiesis','jaeaeich/poiesis','c506d9d','26 Nov 2026'],
  L:['Planetary','stjude-rust-labs/planetary','afe3b0c','10 Dec 2026'],
  A:['TES on Azure','microsoft/ga4gh-tes','010ba71','archived 2025'],
  G:['Gen3 Workflow','uc-cdis/gen3-workflow','6db371f','3 Dec 2026'],
  R:['proTES','elixir-cloud-aai/proTES','7655057','27 Dec 2026']},
  ORDER=Object.keys(SERVERS);
const TES='https://github.com/nextflow-io/nf-ga4gh/blob/main/.github/workflows/tes.yml';
const KINDS={t:'Tested',y:'Yes',p:'Partly',n:'Not found',v:'Passed on'};
// files and cells used more than once
const tk='source/tesk-core/src/tesk_core/filer.py',
  pf='poiesis/core/services/filer/filer_strategy_factory.py',
  ps='docs/app/docs/concepts/storage.md',
  az='src/Tes.Runner/Storage/',
  gv=['v','To Funnel','gen3workflow/routes/ga4gh_tes.py'],
  rv=['v','To the TES servers behind it','docs/configuration.md'],
  N=['n'];
const TABLES=[['Compute',[
['One machine, Docker',{F:['t','','.github/workflows/tests.yaml'],R:rv}],
['Kubernetes',{L:['t','On kind','.github/workflows/CI.yml'],F:['t','On kind and k3d','.github/workflows/integration-tests.yaml'],T:['t','On kind','.github/workflows/ci.yml'],P:['t','On kind','.github/workflows/ci.yml'],G:['y','Through Funnel','docs/helm_chart_architecture.md'],R:rv}],
['AWS Batch',{F:['y','','docs/compute/aws-batch.md'],R:rv}],
['Google Cloud Batch',{F:['p','Only with files in Google buckets','internal/compute/gcp_batch/backend.go'],R:rv}],
['Azure Batch',{A:['y','','src/TesApi.Web/BatchScheduler.cs'],R:rv}],
['Slurm',{F:['y','Test exists, not in CI','docs/compute/slurm.md'],R:rv}],
['PBS / Torque',{F:['y','Test exists, not in CI','docs/compute/pbs-torque.md'],R:rv}],
['Grid Engine',{F:['y','Test exists, not in CI','docs/compute/grid-engine.md'],R:rv}],
['HTCondor',{F:['y','Test exists, not in CI','docs/compute/htcondor.md'],R:rv}],
['Machines of your own',{F:['t','Its own scheduler','docs/compute/deployment.md'],R:rv}]]],
['Files in and out',[
['Amazon S3 and alike',{L:['y','','README.md'],F:['t','MinIO','docs/storage/s3.md'],T:['y','','source/tesk-core/src/tesk_core/filer_s3.py'],P:['t','SeaweedFS',ps],A:['p','Public or signed inputs only',az+'CloudProviderSchemeConverter.cs'],G:['y','One bucket per user, or S3 Files','docs/s3.md'],R:rv}],
['Google Cloud Storage',{L:['y','With HMAC keys','README.md'],F:['y','','docs/storage/google-storage.md'],G:gv,P:['t','Emulator',ps],A:['p','Public or signed inputs only',az+'CloudProviderSchemeConverter.cs'],R:rv}],
['Azure Blob Storage',{L:['y','','README.md'],P:['t','Emulator',ps],A:['y','',az+'ArmUrlTransformationStrategy.cs'],R:rv}],
['HTTP(S)',{L:['y','','api/src/tasks/v1.rs'],F:['y','Public or signed URLs','docs/storage/http.md'],G:gv,T:['y','',tk],P:['y','',pf],A:['p','Inputs',az+'PassThroughUrlTransformationStrategy.cs'],R:rv}],
['FTP',{F:['y','','docs/storage/ftp.md'],G:gv,T:['y','',tk],P:['t','Also FTPS','tests/unit/test_ftp_filer.py'],R:rv}],
['OpenStack Swift',{F:['y','','docs/storage/swift.md'],G:gv,R:rv}],
['Shared file system',{L:['t','Off by default','tests/tests/functional.rs'],F:['t','','docs/storage/local.md'],T:['y','A shared volume','docs/deployment.md'],P:['y','Off by default',ps],R:rv}],
['GA4GH DRS',{P:['p','Inputs, off by default',ps],A:['p','Inputs, with Terra',az+'DrsUriTransformationStrategy.cs'],R:rv}]]],
['Where tasks are kept',[
['Nothing extra to run',{F:['t','BoltDB; Badger too','docs/databases/boltdb.md'],T:['y','Kubernetes itself','docs/architecture.md'],G:gv}],
['PostgreSQL',{L:['t','Required','tests/values.yaml'],F:['t','Docs say early development','docs/databases/postgres.md'],P:['t','Required','poiesis/db/pool.py'],A:['y','','src/Tes/Repository/TesTaskPostgreSqlRepository.cs'],G:gv}],
['MongoDB',{F:['t','Needs a replica set','docs/databases/mongodb.md'],G:gv,R:['y','Required','docs/index.md']}],
['DynamoDB',{F:['y','Not with its own scheduler','docs/databases/dynamodb.md'],G:gv}],
['Google Datastore',{F:['y','Not with its own scheduler','docs/databases/datastore.md'],G:gv}]]],
['Access and operation',[
['OAuth / OIDC tokens',{L:['p','Left to a proxy before it','README.md'],F:['y','','docs/security/oauth2.md'],T:['t','','docs/deployment.md'],P:['y','And API keys','docs/app/docs/concepts/authentication.md'],G:['y','Gen3 policies','docs/authorization.md'],R:['y','','docs/access-control.md']}],
['User name and password',{L:['p','For testing: the password is ignored','README.md'],F:['y','','docs/security/basic.md']}],
['Calls from web pages (CORS)',{T:['y','A list of sites, off by default','docs/configuration.md']}],
['GPUs',{F:['y','','docs/compute/gpus.md'],P:['y','','docs/app/docs/concepts/tasks.md'],A:['y','By machine size','src/Tes/Models/TesResources.cs'],G:['y','By a tag','docs/gpu_support.md'],R:rv}],
['Events to Kafka or Pub/Sub',{F:['y','','internal/events/kafka.go']}],
['Prometheus metrics',{F:['y','','docs/metrics/prometheus.md'],P:['y','','docs/app/docs/guides/monitoring.md'],G:['y','','docs/metrics.md']}],
['TES compliance suite in CI',{F:['t','1.0 and 1.1','.github/workflows/compliance.yaml'],P:['t','1.1','tests/e2e/compliance.sh']}],
['nf-ga4gh, in this project\'s CI',{F:['t','v0.11.8',TES],T:['t','v0.5.0',TES],P:['t','At c506d9d',TES]}]]]];
const $=i=>document.getElementById(i),url=(k,f)=>f.startsWith('https:')?f:`https://github.com/${SERVERS[k][1]}/blob/${SERVERS[k][2]}/${f}`;
const cell=(k,c=N)=>`<td class="${c[0]}">${c[2]?`<a href="${url(k,c[2])}">`:''}<b>${KINDS[c[0]]}</b>${c[1]||''}${c[2]?'</a>':''}</td>`;
$('tables').innerHTML=TABLES.map(([t,r])=>`<div class="scroll"><table><thead><tr><th class="name">${t}</th>${ORDER.map(k=>`<th>${SERVERS[k][0]}</th>`).join('')}</tr></thead><tbody>${r.map(([n,c])=>`<tr><th class="name">${n}</th>${ORDER.map(k=>cell(k,c[k])).join('')}</tr>`).join('')}</tbody></table></div>`).join('');
$('gaps').innerHTML=[['Google Cloud Batch skips other files','Funnel mounts Google buckets there. Inputs from S3 or HTTP, and inline text, are left out without an error. A task should be refused, or the files fetched.'],
['No Azure in Funnel','Neither Azure Batch nor Azure Blob Storage. Microsoft archived its own server in 2025, and no other server here has Azure Batch.'],
['No Google or Azure buckets in TESK','Its file helper knows S3, HTTP, FTP and shared volumes. Poiesis and Planetary have all three clouds on Kubernetes.'],
['DRS is rare','Only Poiesis reads DRS inputs by itself. Elsewhere the client has to look up the object first, as Nextflow with nf-ga4gh does.'],
['HPC is untested','Only Funnel has Slurm, PBS, Grid Engine and HTCondor. Its tests for them exist, but no CI job runs them.'],
['The compliance suite is not everywhere','Funnel runs it with local compute and storage only. TESK, Planetary and proTES don\'t run it in CI.']].map(([h,t])=>`<li><h3>${h}</h3>${t}</li>`).join('');
$('clients').innerHTML=[['Nextflow','With the nf-ga4gh plugin','https://github.com/nextflow-io/nf-ga4gh'],['Sprocket','Runs WDL workflows. Has a TES backend with password, token or OAuth access, beside Docker and Apptainer, and Slurm and LSF as experiments','https://github.com/stjude-rust-labs/sprocket/blob/a9af408/crates/wdl-engine/src/config.rs'],['py-tes','Python library for TES servers. The Snakemake plugin for TES and cwl-tes are built on it','https://github.com/ohsu-comp-bio/py-tes'],['Crankshaft','Rust library for running tasks, with a TES backend','https://github.com/stjude-rust-labs/crankshaft'],['Pulsar','Runs Galaxy\'s jobs, also through TES','https://github.com/galaxyproject/pulsar/blob/4383e3e/pulsar/client/tes.py']].map(([n,t,u])=>`<tr><th class="name"><a href="${u}">${n}</a></th><td>${t}</td></tr>`).join('');
$('from').innerHTML=ORDER.map(k=>`<a href="https://github.com/${SERVERS[k][1]}/tree/${SERVERS[k][2]}">${SERVERS[k][0]} ${SERVERS[k][2]}</a> (${SERVERS[k][3]})`).join(', ')+'.';
const STORAGE=TABLES[1][1],COMPUTE=TABLES[0][1],get=(l,n,k)=>l.find(r=>r[0]===n)[1][k]||N;
$('data').innerHTML=STORAGE.map(r=>`<option>${r[0]}</option>`).join('');$('run').innerHTML=COMPUTE.map(r=>`<option>${r[0]}</option>`).join('');
$('data').value='Google Cloud Storage';$('run').value='AWS Batch';
const far={'Google Cloud Storage':['AWS Batch','Azure Batch'],'Amazon S3 and alike':['Google Cloud Batch','Azure Batch'],'Azure Blob Storage':['AWS Batch','Google Cloud Batch']};
const fit=()=>{const d=$('data').value,r=$('run').value,o=[];
for(const k of ['F','T','P','L','A','G']){let s=get(STORAGE,d,k),c=get(COMPUTE,r,k);
if(s[0]==='n'||c[0]==='n')continue;
if(k==='F'&&r==='Google Cloud Batch'&&d!=='Google Cloud Storage')continue;
const both=s[0]==='t'&&c[0]==='t',part=s[0]==='p',shared=d==='Shared file system'&&/Batch/.test(r);o.push(`<div><h3>${SERVERS[k][0]}</h3><p>${shared?'Partly: only if you give every machine the same file system.':part?`Partly: ${s[1].toLowerCase()}.`:s[0]==='v'?'It passes the task on to Funnel, which can by its code.':both?'Yes, and its CI tests both.':'Yes, by its code and docs. Try it with your own accounts first.'}${k==='A'?' No longer maintained.':''}</p></div>`)}
if(!o.length)o.push(`<div class="no"><h3>No server does this today</h3><p>${r==='Google Cloud Batch'&&get(STORAGE,d,'F')[0]!=='n'?'Funnel on Google Cloud Batch only handles files in Google buckets. Copy the data to one first.':'Change one of the two, or copy the data first.'}</p></div>`);
else if((far[d]||[]).includes(r))o.push('<div><h3>Mind the bill</h3><p>The data leaves its cloud on every run, which that cloud charges for, and the tasks need keys for it.</p></div>');
$('fit').innerHTML=o.join('')};
$('data').onchange=$('run').onchange=fit;fit();
