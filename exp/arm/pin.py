"""pin.py REV: pins another revision of the DataFusion fork, whose dependencies are the same, in Cargo.toml and Cargo.lock"""
import re, sys
for f in ('Cargo.toml', 'Cargo.lock'):
    s = open(f).read(); old = re.search(r'contrast-datafusion(?:", rev = "|\?rev=)([0-9a-f]{40})', s)[1]; n = s.count(old); open(f, 'w').write(s.replace(old, sys.argv[1])); print(f, old, n)
