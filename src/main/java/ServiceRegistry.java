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
    private volatile boolean running = true;
    private static final String SERVICES_ROOT = "/services";

    private final Map<String, String> serviceAddressMap = new HashMap<>();

    public ServiceRegistry(String connectString, int sessionTimeout) {
        this.ZOOKEEPER_ADDRESS = connectString;
        this.SESSION_TIMEOUT = sessionTimeout;
    }

    public void connectToZookeeper() throws IOException {
        this.zooKeeper = new ZooKeeper(ZOOKEEPER_ADDRESS, SESSION_TIMEOUT, this);
    }


    public void close() throws InterruptedException {
        System.out.println("CLosing");
        synchronized (zooKeeper){
            running = false;
            zooKeeper.notifyAll();
        }
        if(zooKeeper != null){
            zooKeeper.close();
        }
    }

    public void run() throws InterruptedException {
        synchronized (zooKeeper) {
            System.out.println("Running " + running);
            while (running) {
                    zooKeeper.wait(); // Wait until a state change occurs, like disconnect or running set to false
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
        synchronized (zooKeeper) {
            switch (watchedEvent.getType()) {
                case None:
                    if (watchedEvent.getState() == Event.KeeperState.SyncConnected) {
                        System.out.println("Successfully connected to Zookeeper");
                        zooKeeper.notifyAll();
                    } else if (watchedEvent.getState() == Event.KeeperState.Expired) {
                        try {
                            zooKeeper.close();
                            connectToZookeeper();  // Attempt to reconnect
                        } catch (IOException | InterruptedException e) {
                            System.out.println("Failed to reconnect to ZooKeeper.");
                            e.printStackTrace();
                            running = false;
                        }
                    } else {

                            System.out.println("Disconnected from Zookeeper event");
                            zooKeeper.notifyAll();

                    }
                    break;
                case NodeChildrenChanged:

                case NodeDataChanged:
                    try {
                        populateRegistry();
                    } catch (InterruptedException | KeeperException e) {
                        e.printStackTrace();
                    }
                    break;

                case NodeDeleted:
                    try {
                        deletefromRegistry(watchedEvent.getPath());
                    } catch (InterruptedException | KeeperException e) {
                        e.printStackTrace();
                    }
                    break;


            }

        }
        }
    }
