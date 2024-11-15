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
        //initialise zookeeper object
        this.zooKeeper = new ZooKeeper(ZOOKEEPER_ADDRESS, SESSION_TIMEOUT, this);
    }


    public void close() throws InterruptedException {
        System.out.println("CLosing");
        synchronized (zooKeeper){
            running = false;
            //notify all threads to prevent deadlocks
            zooKeeper.notifyAll();
        }
        //if there is a node close zookeeper application
        if(zooKeeper != null){
            zooKeeper.close();
        }
    }

    public void run() throws InterruptedException {
        synchronized (zooKeeper) {
            System.out.println("Running " + running);
            //Keep running until running is set to false
            while (running) {
                // Wait while a state change occurs, like disconnect or running set to false
                    zooKeeper.wait();
                }
            }
        }


    public void initialise() throws InterruptedException, KeeperException {
        //Retrieve parent's node meta-data
        Stat parentNode = zooKeeper.exists("/services", this);
        if(parentNode == null){
            //If null create root node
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
            //retrieve service data and store into byte array
            byte[] serviceData = zooKeeper.getData(servicePath, this, null);
            //convert to string
            String serviceAddress = new String(serviceData);

            //if empty populate
            if (!serviceAddress.isEmpty()) {
                serviceAddressMap.put(service, serviceAddress);
            }
        }

    }

    private void deletefromRegistry(String path) throws InterruptedException, KeeperException{
        for(String key: serviceAddressMap.keySet()){
            //split values into two for example (/services/service1) and get service1
           String[] service = path.split("/");
            if(key.equals(service[2])){
                //Remove from map corresponding to the key in the loop
                serviceAddressMap.remove(key);
            }
        }
    }

    public Map<String, String> getServices(){
        System.out.println(serviceAddressMap.size());
        //returns unmodifiable copy of address
        return Collections.unmodifiableMap(serviceAddressMap);
    }

    public void register(String serviceName, String serviceAddress) throws InterruptedException, KeeperException {
        System.out.println("Service Name " +serviceName + " and Service Address: " + serviceAddress );
        //create ephemeral child node under /services and populate with Byte data
        zooKeeper.create(SERVICES_ROOT+"/"+serviceName, serviceAddress.getBytes(), ZooDefs.Ids.OPEN_ACL_UNSAFE,CreateMode.EPHEMERAL);
    }


    @Override
    public void process(WatchedEvent watchedEvent) {
        synchronized (zooKeeper) {
            switch (watchedEvent.getType()) {
                case None:
                    //if connected notify all threads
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
                //wrapped case statement for node changes
                case NodeChildrenChanged:

                case NodeDataChanged:
                    try {
                        //populate registry when node data changed
                        populateRegistry();
                    } catch (InterruptedException | KeeperException e) {
                        e.printStackTrace();
                    }
                    break;

                case NodeDeleted:
                    try {
                        //delete from registry when there is node deletion
                        deletefromRegistry(watchedEvent.getPath());
                    } catch (InterruptedException | KeeperException e) {
                        e.printStackTrace();
                    }
                    break;


            }

        }
        }
    }
