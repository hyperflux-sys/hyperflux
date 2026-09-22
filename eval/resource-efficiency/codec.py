"""Lossless uint64 delta/zigzag/LEB128 records transported in base64 lines."""
import base64,json
MASK=(1<<64)-1

def unpack(data,columns,count):
    previous=[0]*columns; row=[]; value=0; shift=0; seen=0
    for byte in data:
        if shift>=64 or (shift==63 and byte>1):raise ValueError('uint64 varint overflow')
        value|=(byte&127)<<shift
        if byte&128:shift+=7;continue
        i=len(row); delta=(value>>1)^-(value&1);previous[i]=(previous[i]+delta)&MASK;row.append(previous[i]);value=0;shift=0
        if len(row)==columns:yield row;row=[];seen+=1
    if row or shift or seen!=count:raise ValueError(f'truncated records: {seen} != {count}')

def lines(path):
    mode=None;chunks=[];columns=count=0;done=False
    for line in path.read_text().splitlines():
        if line.startswith(('PACKED_HP,','PACKED_LP,')):
            if mode is not None:raise ValueError('nested packed stream')
            mode,c,n=line.split(',');columns=int(c);count=int(n)
            if (mode=='PACKED_HP' and columns not in [20,68]) or (mode=='PACKED_LP' and columns!=6):raise ValueError('unknown record schema')
        elif line.startswith('DATA,'):
            if mode is None:raise ValueError('data without header')
            chunks.append(base64.b64decode(line[5:],validate=True))
        elif line=='PACKED_END':
            if mode is None:raise ValueError('end without header')
            for row in unpack(b''.join(chunks),columns,count):
                if mode=='PACKED_LP':yield 'LP,'+','.join(map(str,row))
                else:
                    r=row[4:] if columns==68 else row[4:12]+[0]*56
                    if columns==20:
                        for i in range(8):r[12+i*5]=row[12+i]
                    yield 'HP,'+','.join(map(str,row[:4]))+','+json.dumps(r)
            mode=None;chunks=[];done=True
        else:yield line
    if mode is not None:raise ValueError('unfinished packed stream')
