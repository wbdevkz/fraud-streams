package demo;

import java.util.*;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.processor.api.*;
import org.apache.kafka.streams.state.*;

public class Detector {
    public static final String INPUT="transfers", OUTPUT="assessments";
    static final String STORE="account-history";
    record Event(int id,long time,int city,int amount,boolean unfamiliar) {
        String wire(){return id+","+time+","+city+","+amount+","+unfamiliar;}
        static Event parse(String value){
            String[] v=value.split(",",-1);
            if(v.length!=5 || !Set.of("true","false").contains(v[4])) throw new IllegalArgumentException();
            Event e=new Event(Integer.parseInt(v[0]),Long.parseLong(v[1]),Integer.parseInt(v[2]),
                Integer.parseInt(v[3]),Boolean.parseBoolean(v[4]));
            if(e.id<0||e.time<0||e.amount<=0||e.city<0||e.city>=9) throw new IllegalArgumentException();
            return e;
        }
    }

    static String assess(List<Event> history, Event e){
        for(Event prior:history) if(prior.id==e.id) return prior.equals(e)?"duplicate":"conflict";
        if(!history.isEmpty() && history.get(history.size()-1).time>e.time) return "late";
        history.removeIf(x->e.time-x.time>60000);
        var flags=new ArrayList<String>();
        if(e.amount>=5000 && e.unfamiliar) flags.add("device");
        if(history.stream().anyMatch(x->x.city!=e.city)) flags.add("location");
        if(history.size()>=3) flags.add("velocity");
        history.add(e);
        if(history.size()>64) history.remove(0);
        return flags.isEmpty()?"clear":String.join("+",flags);
    }

    public static Topology build(){
        var b=new StreamsBuilder();
        var s=Serdes.String();
        b.addStateStore(Stores.keyValueStoreBuilder(Stores.inMemoryKeyValueStore(STORE),s,s));
        b.stream(INPUT,Consumed.with(s,s)).processValues(() -> new Worker(),STORE)
            .to(OUTPUT,Produced.with(s,s));
        return b.build();
    }
    static class Worker extends ContextualFixedKeyProcessor<String,String,String> {
        KeyValueStore<String,String> store;
        public void init(FixedKeyProcessorContext<String,String> ctx){
            super.init(ctx);
            store=ctx.getStateStore(STORE);
        }
        public void process(FixedKeyRecord<String,String> r){
            Event e;
            try {
                if(r.key()==null||r.key().isBlank()||r.value()==null) throw new IllegalArgumentException();
                e=Event.parse(r.value());
            } catch(IllegalArgumentException ex){
                context().forward(r.withValue("invalid"));
                return;
            }
            List<Event> history=new ArrayList<>();
            String cached=store.get(r.key());
            if(cached!=null) for(String v:cached.split(";")) history.add(Event.parse(v));
            String result=assess(history,e);
            store.put(r.key(),String.join(";",history.stream().map(Event::wire).toList()));
            context().forward(r.withValue(e.wire()+","+result));
        }
    }
}
