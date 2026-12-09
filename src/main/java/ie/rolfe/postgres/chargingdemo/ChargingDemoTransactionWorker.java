package ie.rolfe.postgres.chargingdemo;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Random;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;

public class ChargingDemoTransactionWorker extends BaseChargingDemo implements Runnable, AutoCloseable {

    public static final int MAX_QUEUE_SIZE = 10;
    private static final long POLL_MS = 100;
    final ArrayBlockingQueue<TxRequest> requestQueue = new ArrayBlockingQueue<TxRequest>(MAX_QUEUE_SIZE);
    int workerId;
    Connection mainConnection;
    Random r;
    PreparedStatement addCredit;
    PreparedStatement reportUsage;
    UserTransactionState[] users;
    volatile boolean keepGoing = true;


    public ChargingDemoTransactionWorker(int workerId, String hostlist, String username, String password, Random r, UserTransactionState[] users) {
        this.workerId = workerId;
        this.r = r;
        this.users = users;
        try {
            mainConnection = connectPG(hostlist, username, password);
            addCredit = mainConnection.prepareStatement(CALL_ADD_CREDIT);
            reportUsage = mainConnection.prepareStatement(CALL_REPORT_QUOTA_USAGE);
        } catch (Exception e) {
            throw new RuntimeException(e);

        }
    }

    public void setKeepGoing(boolean keepGoing) {
        this.keepGoing = keepGoing;
        workerMsg("KeepGoing set to " + keepGoing + ". Queue size: " + requestQueue.size());
    }

    public boolean addRequest(TxRequest request) {

        boolean nowait = true;
        int attempts = 1;

        final long startMs = System.currentTimeMillis();

        // Block (rather than spin) until the worker has room for this request
        if (!requestQueue.offer(request)) {
            shc.incCounter("QUEUE_OVERFLOW");
            attempts++;
            nowait = false;
            try {
                requestQueue.put(request);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }

        shc.reportLatency(BaseChargingDemo.QUEUE_QUEUE, startMs, "Time spent waiting to join request queue", 10000);
        shc.report(BaseChargingDemo.ATTEMPTS, attempts, "Attempts needed to get into queue", 1000);
        return nowait;

    }

    @Override
    public void run() {

        while (keepGoing) {

            try {
                // Wait for work instead of polling an empty queue; the timeout lets us notice keepGoing
                TxRequest request = requestQueue.poll(POLL_MS, TimeUnit.MILLISECONDS);
                if (request != null) {

                    shc.reportLatency(BaseChargingDemo.QUEUE_LAG, request.createMS, "Time spent in request queue", 10000);
                    try {
                        doTransaction(users, request.randomuser, r, addCredit
                                , request.pid, request.createMS, reportUsage, request.txId);
                    } catch (SQLException e) {
                        // Don't let one failed call kill the worker - its queue would never drain and the
                        // main thread would wait for it forever
                        shc.incCounter("SQL_ERROR");
                        workerMsg("Transaction failed: " + e.getMessage());
                    } finally {
                        users[request.randomuser].endTran();
                    }
                }

            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }

        }

        try {
            mainConnection.close();
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }

    }

    private void workerMsg(String message) {

        msg(workerId + ": " + message);

    }

    public void drain() {
        while (!requestQueue.isEmpty()) {

            try {
                Thread.sleep(1);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }

        }
    }

    @Override
    public void close() throws Exception {
        if (mainConnection != null) {
            mainConnection.close();
        }
    }
}
