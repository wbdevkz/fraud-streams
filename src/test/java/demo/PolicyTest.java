package demo;

import java.util.ArrayList;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static demo.Detector.*;

class PolicyTest {
    final ArrayList<Event> h=new ArrayList<>();
    String add(int id,long t,int city){return assess(h,new Event(id,t,city,100,false));}

    @Test void idempotency(){
        assertEquals("clear",add(1,1,1));
        assertEquals("duplicate",add(1,1,1));
        assertEquals("conflict",add(1,1,2));
        assertEquals(1,h.size());
    }

    @Test void threshold(){
        assertEquals("clear",assess(h,new Event(1,1,2,4999,true)));
        assertEquals("device",assess(h,new Event(2,2,2,5000,true)));
    }

    @Test void window(){
        for(int i=1;i<=3;i++)add(i,i,0);
        assertEquals("location+velocity",add(4,60001,1));
        assertEquals("clear",add(5,120002,0));
    }

    @Test void outOfOrder(){
        add(1,55,0);
        assertEquals("late",add(2,54,1));
        assertEquals(1,h.size());
    }

    @Test void bounded(){
        for(int i=0;i<100;i++)add(i,i,0);
        assertEquals(64,h.size());
    }

    @Test void malformed(){
        for(String bad:new String[]{"broken","1,0,9,10,true","1,0,1,-1,true","2,1,1,1,maybe"})
            assertThrows(IllegalArgumentException.class,()->Event.parse(bad));
    }
}
