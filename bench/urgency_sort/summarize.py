"""Medians within matched layout/case for full HTTP and the page-selection call."""
import gzip
import json
from pathlib import Path
from statistics import median
import sys


def main(path):
    with (gzip.open(path,'rt') if path.suffix=='.gz' else path.open()) as f:
        data=json.load(f)
    for layout in data['layouts']:
        print(list(layout['indexes']) or ['stock indexes'],layout['indexes'],layout['write_control'])
        for case,forms in layout['cases'].items():
            print(case,*['%s %.2f/%.2f [%d]'%(f,median(v['http_ms']),median(v['page_us'])/1000,
                              v['plan']['hits']+v['plan']['reads']) for f,v in forms.items()])
        print()


if __name__=='__main__':
    main(Path(sys.argv[1]))
