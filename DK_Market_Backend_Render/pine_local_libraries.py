"""Versioned, user-supplied Pine libraries. No remote download or JS evaluation."""
import re
from pathlib import Path
ROOT=Path(__file__).resolve().parent/'custom_data'/'pine_libraries'
KEY=re.compile(r'[A-Za-z0-9_][A-Za-z0-9_-]{0,79}/[A-Za-z0-9_][A-Za-z0-9_-]{0,79}/[1-9][0-9]{0,8}\Z')

def source(key):
    if not KEY.fullmatch(key):raise ValueError('Invalid Pine library path; expected Author/Library/Version')
    path=(ROOT/(key+'.pine')).resolve()
    if not path.is_relative_to(ROOT.resolve()):raise ValueError('Library outside local folder')
    try:
        if path.stat().st_size>200000:raise ValueError('Library exceeds 200 KB')
        text=path.read_text(encoding='utf-8-sig')
    except FileNotFoundError:raise ValueError('Missing local library: '+key+' (custom_data/pine_libraries/'+key+'.pine)') from None
    if not re.search(r'^\s*//@version\s*=\s*[56]\s*$',text,re.M):raise ValueError('Library requires Pine v5/v6')
    masked=re.sub(r'"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|//[^\n]*',' ',text)
    if not re.search(r'\blibrary\s*\(',masked):raise ValueError('Expected library() declaration')
    if re.search(r'\brequest\s*\.',masked):raise ValueError('Library data requests not connected to DK planner yet')
    return {'path':key,'source':text}
