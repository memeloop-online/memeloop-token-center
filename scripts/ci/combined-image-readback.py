import pathlib,os,json,gzip,hashlib,re
root=pathlib.Path(os.environ['RUNNER_TEMP']);reports={}
for name,web in [('service',root/'transport-service/web'),('browser',root/'transport-browser'),('image',root/'final-image-web')]:
    manifest=json.loads((web/'mtc-internal-encodings/manifest.json').read_text())
    assert manifest['version']==1
    targets={str(p.relative_to(web)) for p in (web/'assets').iterdir() if re.fullmatch(r'[^/\\]+-[A-Za-z0-9_-]{8}\.(js|css)',p.name)}
    assert len(targets)>=97 and len(manifest['entries'])>=96,(name,len(targets),len(manifest['entries']))
    assert set(manifest['entries'])<=targets
    rows=[]
    for path,entry in sorted(manifest['entries'].items()):
        source=(web/path).read_bytes();encoded=(web/'mtc-internal-encodings'/entry['representation']).read_bytes()
        observation={'root':name,'path':path,'source_length':len(source),'gzip_length':len(encoded),'expected':entry}
        pathlib.Path('evidence/latest-sidecar.json').write_text(json.dumps(observation,indent=2))
        assert len(source)==entry['source_length'] and len(encoded)==entry['gzip_length'],observation
        assert hashlib.sha256(source).hexdigest()==entry['source_sha256'],observation
        assert hashlib.sha256(encoded).hexdigest()==entry['gzip_sha256'],observation
        assert gzip.decompress(encoded)==source,observation
        rows.append({'path':path,**entry})
    missing=sorted(targets-set(manifest['entries']))
    assert missing,'actual build has permanent no-variant target for HTTP test'
    for path in missing:
        source=(web/path).read_bytes()
        assert len(gzip.compress(source,compresslevel=6,mtime=0))>=len(source),(name,path)
    operator=(web/'operator.html').read_text();portal=(web/'index.html').read_text()
    links=re.findall(r'<link rel="modulepreload" crossorigin href="[^" ]*/Operator-[^"/]+\.js"\s*/?>',operator)
    assert len(links)==1,(name,links)
    assert operator.replace(links[0],'')==portal,(name,'only Operator document preload differs')
    reports[name]={'entries':rows,'targets':sorted(targets),'stable_identity':missing,'operator_document_sha256':hashlib.sha256(operator.encode()).hexdigest(),'portal_document_sha256':hashlib.sha256(portal.encode()).hexdigest()}
assert reports['service']==reports['browser']==reports['image']
pathlib.Path('evidence/all-sidecars.json').write_text(json.dumps({'product_head':os.environ['PRODUCT_HEAD'],'sealed_revision':os.environ['SEALED_REVISION'],'reports':reports},indent=2))
print('Exact full sidecar/identity and document equality across transported service, browser artifact and loaded final image')
