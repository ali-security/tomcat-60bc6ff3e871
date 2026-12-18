/*
 *  Licensed to the Apache Software Foundation (ASF) under one or more
 *  contributor license agreements.  See the NOTICE file distributed with
 *  this work for additional information regarding copyright ownership.
 *  The ASF licenses this file to You under the Apache License, Version 2.0
 *  (the "License"); you may not use this file except in compliance with
 *  the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
package org.apache.tomcat.websocket.server;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import jakarta.websocket.OnOpen;
import jakarta.websocket.Session;
import jakarta.websocket.server.ServerEndpointConfig;

import org.junit.Assert;
import org.junit.Test;

import org.apache.catalina.Context;
import org.apache.catalina.servlets.DefaultServlet;
import org.apache.catalina.startup.Tomcat;
import org.apache.tomcat.unittest.TesterServletContext;
import org.apache.tomcat.websocket.WebSocketBaseTest;

/*
 * Tests for the WebSocket write timeouts (CVE-2026-79677).
 */
public class TestWsWriteTimeout extends WebSocketBaseTest {

    private static final long SEND_TIMEOUT_MILLIS = 3000;
    /*
     * Large enough that the slow client can't read the complete message in the time allowed for the test. At most
     * CLIENT_READ_SIZE bytes are read every CLIENT_READ_INTERVAL_MILLIS (~50kB/s) so reading the message would take
     * several minutes.
     */
    private static final int MESSAGE_SIZE = 8 * 1024 * 1024;
    private static final int CLIENT_READ_SIZE = 1024;
    private static final long CLIENT_READ_INTERVAL_MILLIS = 20;
    private static final long MAX_WAIT_MILLIS = 30000;

    /*
     * Statics used to pass state to instances that are configured and created by class name so there is no easy way to
     * configure the created instances directly.
     *
     * Every component that uses these statics takes a local copy ASAP to avoid issues with previous test runs retaining
     * references to the instance stored in the static and interfering with the current test run.
     */
    private static volatile boolean initialBlocking;
    private static volatile SendOutcome initialSendOutcome;


    /*
     * Endpoints with the same timeout expiry must all be tracked. Previously, only one of them was tracked and the
     * write timeouts for the others were lost.
     */
    @Test
    public void testSameTimeoutExpiry() throws Exception {
        WsServerContainer sc = new WsServerContainer(new TesterServletContext());
        WsWriteTimeout wsWriteTimeout = sc.getTimeout();

        // Same expiry, in the past, for every endpoint so they should all time out
        long timeoutExpiry = System.currentTimeMillis() - 1000;
        TesterTimeoutEndpoint[] endpoints = new TesterTimeoutEndpoint[4];
        for (int i = 0; i < endpoints.length; i++) {
            endpoints[i] = new TesterTimeoutEndpoint(sc, timeoutExpiry);
        }

        try {
            for (TesterTimeoutEndpoint endpoint : endpoints) {
                wsWriteTimeout.register(endpoint);
            }

            // Run the background process directly rather than waiting for the background thread
            for (int i = 0; i < 3 && !allTimedOut(endpoints); i++) {
                wsWriteTimeout.backgroundProcess();
            }

            for (int i = 0; i < endpoints.length; i++) {
                Assert.assertTrue("Write timeout lost for endpoint [" + i + "]", endpoints[i].isTimedOut());
            }
        } finally {
            for (TesterTimeoutEndpoint endpoint : endpoints) {
                wsWriteTimeout.unregister(endpoint);
            }
        }
    }


    /*
     * The timeout may be processed after the write has completed. That must not trigger a timeout or close the
     * connection.
     */
    @Test
    public void testTimeoutAfterWriteCompleted() throws Exception {
        WsServerContainer sc = new WsServerContainer(new TesterServletContext());
        TesterCloseEndpoint endpoint = new TesterCloseEndpoint(sc);

        // No write in progress
        endpoint.onTimeout(false, System.currentTimeMillis() + 1000);

        Assert.assertFalse(endpoint.isClosed());
    }


    @Test
    public void testSlowClientBlockingNonAsyncIO() throws Exception {
        doTestSlowClient(false, true);
    }


    @Test
    public void testSlowClientBlockingAsyncIO() throws Exception {
        doTestSlowClient(true, true);
    }


    @Test
    public void testSlowClientNonBlockingNonAsyncIO() throws Exception {
        doTestSlowClient(false, false);
    }


    @Test
    public void testSlowClientNonBlockingAsyncIO() throws Exception {
        doTestSlowClient(true, false);
    }


    /*
     * The write timeout applies to the complete message. A client that reads just often enough to ensure that the
     * server is able to make some progress with every write to the network must not be able to extend the time taken
     * to send the message beyond the write timeout.
     */
    private void doTestSlowClient(boolean useAsyncIO, boolean blocking) throws Exception {
        // Configure the statics
        initialBlocking = blocking;
        initialSendOutcome = new SendOutcome();

        // Local copies of the statics used in this method
        SendOutcome sendOutcome = initialSendOutcome;

        Tomcat tomcat = getTomcatInstance();
        Assert.assertTrue(tomcat.getConnector().setProperty("useAsyncIO", Boolean.toString(useAsyncIO)));
        // Small send buffer so the server makes progress with the write every time the client reads some data
        Assert.assertTrue(tomcat.getConnector().setProperty("socket.txBufSize", "8192"));

        // No file system docBase required
        Context ctx = getProgrammaticRootContext();
        ctx.addApplicationListener(SlowClientConfig.class.getName());
        Tomcat.addServlet(ctx, "default", new DefaultServlet());
        ctx.addServletMappingDecoded("/", "default");

        tomcat.start();

        boolean sendComplete;
        long start = System.nanoTime();
        try (Socket socket = new Socket()) {
            // Small receive buffer so the client controls the rate at which the server can write
            socket.setReceiveBufferSize(8192);
            socket.setSoTimeout(1000);
            socket.connect(new InetSocketAddress("localhost", getPort()));

            OutputStream os = socket.getOutputStream();
            os.write(createUpgradeRequest(SlowClientConfig.PATH).getBytes(StandardCharsets.ISO_8859_1));
            os.flush();

            // Read the response (upgrade response and then the message) slowly
            InputStream is = socket.getInputStream();
            byte[] buf = new byte[CLIENT_READ_SIZE];
            while (!sendOutcome.latch.await(CLIENT_READ_INTERVAL_MILLIS, TimeUnit.MILLISECONDS) &&
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < MAX_WAIT_MILLIS) {
                try {
                    is.read(buf);
                } catch (IOException ioe) {
                    // Ignore - expected once the server closes the connection
                }
            }
            // Check before the client closes the connection as that will cause the send to complete
            sendComplete = sendOutcome.latch.getCount() == 0;
        }
        long duration = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        Assert.assertTrue("Send still in progress after [" + duration + "] ms", sendComplete);
        Assert.assertNotNull("Send of [" + MESSAGE_SIZE + "] bytes to a slow client did not time out",
                sendOutcome.error);
    }


    private static String createUpgradeRequest(String path) {
        String[] upgradeRequestLines = { "GET " + path + " HTTP/1.1", "Connection: Upgrade", "Host: localhost:8080",
                "Origin: localhost:8080", "Sec-WebSocket-Key: OEvAoAKn5jsuqv2/YJ1Wfg==", "Sec-WebSocket-Version: 13",
                "Upgrade: websocket" };
        StringBuilder sb = new StringBuilder();
        for (String line : upgradeRequestLines) {
            sb.append(line);
            sb.append("\r\n");
        }
        sb.append("\r\n");
        return sb.toString();
    }


    private static boolean allTimedOut(TesterTimeoutEndpoint[] endpoints) {
        for (TesterTimeoutEndpoint endpoint : endpoints) {
            if (!endpoint.isTimedOut()) {
                return false;
            }
        }
        return true;
    }


    private static class TesterTimeoutEndpoint extends WsRemoteEndpointImplServer {

        private final WsWriteTimeout wsWriteTimeout;
        private final long timeoutExpiry;
        private volatile boolean timedOut = false;

        TesterTimeoutEndpoint(WsServerContainer serverContainer, long timeoutExpiry) {
            super(null, null, serverContainer, null);
            this.wsWriteTimeout = serverContainer.getTimeout();
            this.timeoutExpiry = timeoutExpiry;
        }

        @Override
        protected long getTimeoutExpiry() {
            return timeoutExpiry;
        }

        @Override
        protected void onTimeout(boolean useDispatch, long now) {
            timedOut = true;
            wsWriteTimeout.unregister(this);
        }

        boolean isTimedOut() {
            return timedOut;
        }
    }


    private static class TesterCloseEndpoint extends WsRemoteEndpointImplServer {

        private volatile boolean closed = false;

        TesterCloseEndpoint(WsServerContainer serverContainer) {
            super(null, null, serverContainer, null);
        }

        @Override
        protected void doClose() {
            closed = true;
        }

        boolean isClosed() {
            return closed;
        }
    }


    private static class SendOutcome {
        private final CountDownLatch latch = new CountDownLatch(1);
        private volatile Throwable error = null;
    }


    public static class SlowClientConfig extends TesterEndpointConfig {

        public static final String PATH = "/slowClient";

        @Override
        protected ServerEndpointConfig getServerEndpointConfig() {
            return ServerEndpointConfig.Builder.create(SlowClientEndpoint.class, PATH).build();
        }
    }


    public static class SlowClientEndpoint {

        private final boolean blocking = initialBlocking;
        private final SendOutcome sendOutcome = initialSendOutcome;

        @OnOpen
        public void onOpen(Session session) {
            // Send on a non-container thread
            Runnable r = () -> {
                try {
                    ByteBuffer message = ByteBuffer.allocate(MESSAGE_SIZE);
                    if (blocking) {
                        session.getUserProperties().put(
                                org.apache.tomcat.websocket.Constants.BLOCKING_SEND_TIMEOUT_PROPERTY,
                                Long.valueOf(SEND_TIMEOUT_MILLIS));
                        session.getBasicRemote().sendBinary(message);
                    } else {
                        session.getAsyncRemote().setSendTimeout(SEND_TIMEOUT_MILLIS);
                        session.getAsyncRemote().sendBinary(message).get();
                    }
                } catch (Throwable t) {
                    sendOutcome.error = t;
                }
                sendOutcome.latch.countDown();
            };
            new Thread(r).start();
        }
    }
}
