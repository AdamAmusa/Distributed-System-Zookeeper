import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooKeeper;
import java.io.IOException;

public class ServiceRegistry implements Watcher {
    private static String ZOOKEEPER_ADDRESS;
    private static int SESSION_TIMEOUT;
    private ZooKeeper zooKeeper;
    private volatile boolean connected = false;

    public static void main(String[] args) throws IOException, InterruptedException {
        ServiceRegistry registry = new ServiceRegistry("localhost:2181", 3000);
        registry.connectToZookeeper();

        // Wait for connection to establish
        registry.waitForConnection();

        // Keep the application running
        Thread.sleep(Long.MAX_VALUE);
    }

    public ServiceRegistry(String connectString, int sessionTimeout) {
        this.ZOOKEEPER_ADDRESS = connectString;
        this.SESSION_TIMEOUT = sessionTimeout;
    }

    public void connectToZookeeper() throws IOException {
        this.zooKeeper = new ZooKeeper(ZOOKEEPER_ADDRESS, SESSION_TIMEOUT, this);
    }

    public void waitForConnection() throws InterruptedException {
        synchronized (this) {
            while (!connected) {
                wait();
            }
        }
    }

    public void close() throws InterruptedException {
        zooKeeper.close();
    }

    @Override
    public void process(WatchedEvent watchedEvent) {
        switch (watchedEvent.getType()) {
            case None:
                switch (watchedEvent.getState()) {
                    case SyncConnected:
                        System.out.println("Successfully connected to Zookeeper");
                        synchronized (this) {
                            connected = true;
                            notifyAll();
                        }
                        break;
                    case Disconnected:
                        System.out.println("Disconnected from Zookeeper event");
                        synchronized (this) {
                            connected = false;
                        }
                        break;
                }
                break;
        }
    }
}