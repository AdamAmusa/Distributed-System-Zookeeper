import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooKeeper;

import java.io.IOException;
import java.security.Provider;

public class ServiceRegistry implements Watcher {

    private static  String ZOOKEEPER_ADDRESS;
    private static int SESSION_TIMEOUT;

    private ZooKeeper zooKeeper;


    public static void main(String[] args) throws IOException {
        ServiceRegistry registry = new ServiceRegistry("localhost:2181", 3000);
        registry.connectToZookeeper();

    }

    public ServiceRegistry(String connectString, int sessionTimeout){
        this.ZOOKEEPER_ADDRESS = connectString;
        this.SESSION_TIMEOUT = sessionTimeout;
    }


    public void connectToZookeeper() throws IOException {
        this.zooKeeper = new ZooKeeper(ZOOKEEPER_ADDRESS, SESSION_TIMEOUT, this);
    }

    public void close() throws InterruptedException {
        zooKeeper.close();
    }


    @Override
    public void process(WatchedEvent watchedEvent) {

    }
}
