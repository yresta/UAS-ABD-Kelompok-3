"""Data buatan kecil khusus pengujian, bukan dataset atau volume proyek."""
import csv,json,subprocess,sys,tempfile,unittest
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'scripts'))
from make_events import make_events
HEADER='YEAR MONTH DAY DAY_OF_WEEK AIRLINE FLIGHT_NUMBER TAIL_NUMBER ORIGIN_AIRPORT DESTINATION_AIRPORT SCHEDULED_DEPARTURE DEPARTURE_TIME DEPARTURE_DELAY TAXI_OUT WHEELS_OFF SCHEDULED_TIME ELAPSED_TIME AIR_TIME DISTANCE WHEELS_ON TAXI_IN SCHEDULED_ARRIVAL ARRIVAL_TIME ARRIVAL_DELAY DIVERTED CANCELLED CANCELLATION_REASON AIR_SYSTEM_DELAY SECURITY_DELAY AIRLINE_DELAY LATE_AIRCRAFT_DELAY WEATHER_DELAY'.split()

def row(airline,flight,delay,cancel='0',clock='0600'):
    r=['']*31
    for i,v in {0:'2015',1:'1',2:'1',3:'4',4:airline,5:flight,7:'LAX',8:'JFK',9:clock,11:delay,23:'0',24:cancel}.items():r[i]=v
    return r

class TestLocal(unittest.TestCase):
    def test_mr(self):
        import io
        s=io.StringIO(); w=csv.writer(s); w.writerows([HEADER,row('AA','1','-5'),row('AA','2','15'),row('AA','3','', '1'),row('AA','4',''),row('DL','5','40'),row('DL','6','14')])
        m=subprocess.run([sys.executable,str(ROOT/'mapreduce/mapper.py')],input=s.getvalue(),text=True,capture_output=True,check=True)
        reduced=subprocess.run([sys.executable,str(ROOT/'mapreduce/reducer.py')],input='\n'.join(sorted(m.stdout.splitlines()))+'\n',text=True,capture_output=True,check=True)
        self.assertEqual(reduced.stdout.splitlines(),['AA\t4\t1\t2\t1\t50.0000\t15.0000','DL\t2\t0\t2\t1\t50.0000\t40.0000'])
    def test_events(self):
        with tempfile.TemporaryDirectory() as d:
            src=Path(d)/'flights.csv'; dst=Path(d)/'events.jsonl'; x=row('AA','1','-5','0','2400')
            with src.open('w',newline='') as f: csv.writer(f).writerows([HEADER,x,x,row('AA','2','','1','0100'),row('AA','3','20','0','9999')])
            make_events(src,dst,2)
            e=[json.loads(s) for s in dst.read_text().splitlines()]
            self.assertEqual(len(e),2); self.assertIsNone(e[0]['departure_delay']); self.assertEqual(e[1]['timestamp'],'2015-01-02T00:00:00'); self.assertEqual(e[1]['departure_delay'],-5)

if __name__=='__main__':unittest.main()
