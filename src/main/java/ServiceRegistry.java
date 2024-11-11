import org.apache.zookeeper.*;
import org.apache.zookeeper.data.Stat;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;


public class ServiceRegistry implements Watcher {
    private static String ZOOKEEPER_ADDRESS;
    private static int SESSION_TIMEOUT;
    private ZooKeeper zooKeeper;
    private volatile boolean connected = false;
    private static final String SERVICES_ROOT = "/services";

    private final Map<String, String> serviceAddressMap = new HashMap<>();
    public static void main(String[] args) throws IOException, InterruptedException, KeeperException {
        ServiceRegistry registry = new ServiceRegistry("localhost:2181", 3000);
        registry.connectToZookeeper();
        registry.initialise();
        registry.run();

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
        System.out.println("CLosing");
        synchronized (this) {
            connected = false;
            notifyAll();
        }
        zooKeeper.close();
    }

    public void run() throws InterruptedException {
        synchronized (zooKeeper) {
            while(connected){
                zooKeeper.wait();
            }
        }
    }

    public void initialise() throws InterruptedException, KeeperException {
        Stat parentNode = zooKeeper.exists("/services", this);
        if(parentNode == null){
            zooKeeper.create(SERVICES_ROOT, new byte[]{}, ZooDefs.Ids.OPEN_ACL_UNSAFE,CreateMode.PERSISTENT);
            System.out.println("Created services root node: " + SERVICES_ROOT);
        }

            populateRegistry();



    }



    private void populateRegistry() throws InterruptedException, KeeperException {
        //Key: Service Name
        //Value: Service Address
        List<String> services = zooKeeper.getChildren(SERVICES_ROOT, this);

        // Populate map with service data
        for (String service : services) {
            String servicePath = SERVICES_ROOT + "/" + service;
            byte[] serviceData = zooKeeper.getData(servicePath, this, null);
            String serviceAddress = new String(serviceData);

            if (!serviceAddress.isEmpty()) {
                serviceAddressMap.put(service, serviceAddress);
            }
        }

    }

    private void deletefromRegistry(String path) throws InterruptedException, KeeperException{
        for(String key: serviceAddressMap.keySet()){
           String[] service = path.split("/");
            if(key.equals(service[2])){
                serviceAddressMap.remove(key);
            }
        }
    }

    public Map<String, String> getServices(){
        System.out.println(serviceAddressMap.size());
        return Collections.unmodifiableMap(serviceAddressMap);//returns unmodifiable copy of address
    }

    public void register(String serviceName, String serviceAddress) throws InterruptedException, KeeperException {
        System.out.println("Service Name " +serviceName + " and Service Address: " + serviceAddress );
        zooKeeper.create(SERVICES_ROOT+"/"+serviceName, serviceAddress.getBytes(), ZooDefs.Ids.OPEN_ACL_UNSAFE,CreateMode.EPHEMERAL);
    }


    @Override
    public void process(WatchedEvent watchedEvent) {
        synchronized (this) {
            switch (watchedEvent.getType()) {
                case None:
                    if (watchedEvent.getState() == Event.KeeperState.SyncConnected) {
                        System.out.println("Successfully connected to Zookeeper");
                        connected = true;
                        this.notifyAll();
                    } else if (watchedEvent.getState() == Event.KeeperState.Expired) {
                        connected = false;
                        try {
                            zooKeeper.close();
                            connectToZookeeper();  // Attempt to reconnect
                        } catch (IOException | InterruptedException e) {
                            System.out.println("Failed to reconnect to ZooKeeper.");
                            e.printStackTrace();
                        }
                    } else {
                        synchronized (this) {
                            System.out.println("Disconnected from Zookeeper event");
                            connected = false;
                            this.notifyAll();
                        }
                    }
                    break;
                case NodeChildrenChanged:

                case NodeDataChanged:
                    try {
                        System.out.println("Node data changed: " + watchedEvent.getPath());
                        populateRegistry();
                    } catch (InterruptedException | KeeperException e) {
                        e.printStackTrace();
                    }
                    break;

                case NodeDeleted:
                    try {
                        System.out.println("Trying to delete node " + watchedEvent.getPath());
                        deletefromRegistry(watchedEvent.getPath());
                    } catch (InterruptedException | KeeperException e) {
                        e.printStackTrace();
                    }
                    break;

            }

        }
        }
    }
