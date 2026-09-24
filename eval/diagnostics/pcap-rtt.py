#!/usr/bin/env python3
"""Read benchmark Ethernet/IPv4 TCP capture and match binary Memcached opaque IDs."""
import argparse, collections, csv, json, math, struct
from pathlib import Path
p=argparse.ArgumentParser();p.add_argument('pcap',type=Path);p.add_argument('raw_csv',type=Path);a=p.parse_args()
data=a.pcap.read_bytes();endian='<' if data[:4]==b'\xd4\xc3\xb2\xa1' else '>'
assert struct.unpack(endian+'I',data[20:24])[0]==1, 'Ethernet capture required'
offset=24;requests={};matched=[];counts=collections.Counter();zero_windows=0;packets=0
while offset+16<=len(data):
 sec,usec,n,_=struct.unpack_from(endian+'IIII',data,offset);offset+=16
 frame=data[offset:offset+n];offset+=n
 if len(frame)<54 or frame[12:14]!=b'\x08\x00':continue
 ip=14; ihl=(frame[ip]&15)*4
 if frame[ip+9]!=6:continue
 tcp=ip+ihl; src,dst,seq,ack=struct.unpack_from('!HHII',frame,tcp)
 header=(frame[tcp+12]>>4)*4;payload=frame[tcp+header:]
 packets+=1;zero_windows+=struct.unpack_from('!H',frame,tcp+14)[0]==0
 if len(payload)<24 or payload[0] not in [0x80,0x81]:continue
 opaque=struct.unpack_from('!I',payload,12)[0];stamp=sec+usec/1e6
 if dst==11211:
  requests[(src,opaque)]=(stamp,seq);counts[src]+=1
 elif src==11211 and (dst,opaque) in requests:
  start,_=requests.pop((dst,opaque));matched.append((dst,opaque,(stamp-start)*1e6))
preload=counts.most_common(1)[0][0]
with a.raw_csv.open() as f:
 raw={int(r['request_id']):r for r in csv.DictReader(f) if 2_000_000_000<=int(r['submit_ns'])<4_000_000_000}
pairs=[dict(port=port,id=rid,packet_rtt_us=us,driver_wire_us=int(raw[rid]['wire_rtt_ns'])/1000) for port,rid,us in matched if port!=preload and rid in raw]
def quant(v,q):
 v=sorted(v);return v[max(0,math.ceil(q*len(v))-1)] if v else None
print(json.dumps(dict(packets=packets,zero_windows=zero_windows,flows=len(counts),matched_measured=len(pairs),packet_p50_us=quant([x['packet_rtt_us'] for x in pairs],.5),packet_p99_us=quant([x['packet_rtt_us'] for x in pairs],.99),largest_driver_delays=sorted(pairs,key=lambda r:r['driver_wire_us'],reverse=True)[:12]),indent=2))
