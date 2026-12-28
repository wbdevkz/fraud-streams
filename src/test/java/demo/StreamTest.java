package demo;

import java.util.*;
import java.util.concurrent.*;
import java.nio.file.*;
import java.time.Duration;
import java.net.*;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.*;
import org.apache.kafka.streams.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;
import static demo.Detector.*;

class StreamTest {
    @TempDir Path temp;
    final ObjectMapper json=new ObjectMapper();
    record Point(int id,int city,int amount,String reason,long latency){}
    record Frame(int rate,int p95,int pending,List<Point> points){}
    final List<Frame> frames=new ArrayList<>();

    HttpServer serve() throws Exception {
        var http=HttpServer.create(new InetSocketAddress("127.0.0.1",8078),0);
        http.createContext("/",x->{
            String path=x.getRequestURI().getPath();
            byte[] data;
            if(path.equals("/frames")){
                synchronized(frames){data=json.writeValueAsBytes(frames);}
                x.getResponseHeaders().set("Content-Type","application/json");
            }else if(path.equals("/")){
                data=Files.readAllBytes(Path.of("docs/index.html"));
                x.getResponseHeaders().set("Content-Type","text/html; charset=utf-8");
            }else{x.sendResponseHeaders(404,-1);x.close();return;}
            x.getResponseHeaders().set("Cache-Control","no-store");
            x.sendResponseHeaders(200,data.length);
            try(var out=x.getResponseBody()){out.write(data);}
        });
        http.start();
        return http;
    }

    @Test void pipeline() throws Exception {
        var broker=new EmbeddedKafkaKraftBroker(1,3,INPUT,OUTPUT);
        broker.afterPropertiesSet();
        boolean live=Boolean.getBoolean("live");
        HttpServer server=live?serve():null;
        try{
            var p=new Properties();
            p.put("bootstrap.servers",broker.getBrokersAsString());
            p.put("application.id","pulse");
            p.put("state.dir",temp.toString());
            p.put("commit.interval.ms",100);
            p.put("num.stream.threads",2);
            var cp=new Properties();
            cp.put("bootstrap.servers",broker.getBrokersAsString());
            cp.put("group.id","monitor");
            cp.put("auto.offset.reset","earliest");
            try(var streams=new KafkaStreams(build(),p);
                var producer=new KafkaProducer<String,String>(cp,new StringSerializer(),new StringSerializer());
                var reader=new KafkaConsumer<String,String>(cp,new StringDeserializer(),new StringDeserializer())){
                streams.start();
                reader.subscribe(List.of(OUTPUT));
                var rng=new Random(471);
                int total=0;
                long begin=System.nanoTime();
                int rounds=live?Integer.getInteger("rounds",3600):Boolean.getBoolean("record")?48:6;
                for(int batch=0;batch<rounds;batch++){
                    long start=System.nanoTime();
                    int size=80+rng.nextInt(120);
                    var sent=new HashMap<Integer,Long>();
                    for(int i=0;i<size;i++){
                        int account=rng.nextInt(300);
                        int city=rng.nextInt(80)==0?(account+1)%9:account%9;
                        var e=new Event(++total,total*300L,city,1+rng.nextInt(6400),rng.nextInt(14)==0);
                        sent.put(total,System.nanoTime());
                        producer.send(new ProducerRecord<>(INPUT,"A"+account,e.wire()));
                    }
                    producer.flush();
                    var points=new ArrayList<Point>();
                    int peak=0;
                    while(!sent.isEmpty()){
                        assertTrue(System.nanoTime()-start<45_000_000_000L,"Consumer stalled");
                        var records=reader.poll(Duration.ofMillis(100));
                        if(records.isEmpty()) continue;
                        peak=Math.max(peak,sent.size()-records.count());
                        long received=System.nanoTime();
                        for(var rec:records){
                            var v=rec.value().split(",");
                            int id=Integer.parseInt(v[0]);
                            long ms=(received-sent.remove(id))/1_000_000;
                            points.add(new Point(id,Integer.parseInt(v[2]),Integer.parseInt(v[3]),v[5],ms));
                        }
                    }
                    int rate=(int)(size*1e9/(System.nanoTime()-start));
                    int p95=points.stream().mapToInt(x->(int)x.latency).sorted().toArray()[(int)Math.ceil(size*.95)-1];
                    synchronized(frames){
                        frames.add(new Frame(rate,p95,peak,points));
                        if(frames.size()>60)frames.remove(0);
                    }
                    if(live) Thread.sleep(1000);
                }
                System.out.printf("MEASURE %d events in %.2fs%n",total,(System.nanoTime()-begin)/1e9);
                var all=frames.stream().flatMap(f->f.points.stream()).toList();
                if(!live)assertEquals(total,all.size());
                for(String rule:List.of("device","velocity","location","clear"))
                    assertTrue(all.stream().anyMatch(x->x.reason.contains(rule)),rule);
                if(Boolean.getBoolean("record")&&!live)
                    Files.writeString(Path.of("docs/replay.js"),"const recorded="+json.writeValueAsString(frames)+";");
            }
        }finally{
            if(server!=null)server.stop(0);
            broker.destroy();
        }
    }
}
