/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.tomcat.websocket;

import java.net.URI;
import java.util.List;

import jakarta.servlet.ServletContextEvent;
import jakarta.websocket.ClientEndpointConfig;
import jakarta.websocket.DeploymentException;
import jakarta.websocket.EncodeException;
import jakarta.websocket.Encoder;
import jakarta.websocket.Endpoint;
import jakarta.websocket.EndpointConfig;
import jakarta.websocket.OnMessage;
import jakarta.websocket.Session;
import jakarta.websocket.server.ServerContainer;
import jakarta.websocket.server.ServerEndpoint;
import jakarta.websocket.server.ServerEndpointConfig;

import org.junit.Assert;
import org.junit.Test;

import org.apache.tomcat.websocket.TesterMessageCountClient.TesterAnnotatedEndpoint;
import org.apache.tomcat.websocket.TesterMessageCountClient.TesterProgrammaticEndpoint;
import org.apache.tomcat.websocket.server.WsContextListener;

/*
 * Checks that the end point instances and the encoders the WebSocket implementation obtains from the instance manager
 * are released when the session closes, including when the connection could not be fully established.
 */
public class TestWsSessionResourceRelease extends WebSocketBaseTest {

    private static final String PATH_ON_OPEN_FAILURE = "/onOpenFailure";
    private static final String PATH_POJO = "/pojo";

    private static volatile TesterInstanceManager serverInstanceManager;


    /*
     * The server end point's onOpen method throws an exception. The end point and the encoders must be released.
     */
    @Test
    public void testServerOnOpenFailureReleasesEndpointAndEncoders() throws Exception {
        serverInstanceManager = new TesterInstanceManager();
        startServer(Config.class);

        WsWebSocketContainer wsContainer = new WsWebSocketContainer();
        try {
            try {
                Session wsSession = wsContainer.connectToServer(TesterProgrammaticEndpoint.class,
                        ClientEndpointConfig.Builder.create().build(),
                        new URI("ws://localhost:" + getPort() + PATH_ON_OPEN_FAILURE));
                if (wsSession.isOpen()) {
                    wsSession.close();
                }
            } catch (Exception e) {
                // May happen depending on timing as the server closes the connection.
            }

            waitForRelease(serverInstanceManager, OnOpenFailureEndpoint.class, ServerEncoder.class);

            Assert.assertEquals(1, serverInstanceManager.getCreatedCount(OnOpenFailureEndpoint.class));
            Assert.assertEquals(1, serverInstanceManager.getCreatedCount(ServerEncoder.class));
            Assert.assertEquals(0, serverInstanceManager.getLiveCount(OnOpenFailureEndpoint.class));
            Assert.assertEquals(0, serverInstanceManager.getLiveCount(ServerEncoder.class));
        } finally {
            wsContainer.destroy();
        }
    }


    /*
     * The POJO server end point is wrapped by the WebSocket implementation. The POJO, not the wrapper, must be
     * released when the session closes.
     */
    @Test
    public void testServerPojoEndpointReleasedOnClose() throws Exception {
        serverInstanceManager = new TesterInstanceManager();
        startServer(Config.class);

        WsWebSocketContainer wsContainer = new WsWebSocketContainer();
        try {
            Session wsSession = wsContainer.connectToServer(TesterProgrammaticEndpoint.class,
                    ClientEndpointConfig.Builder.create().build(),
                    new URI("ws://localhost:" + getPort() + PATH_POJO));
            wsSession.close();

            waitForRelease(serverInstanceManager, PojoServerEndpoint.class, ServerEncoder.class);

            Assert.assertEquals(1, serverInstanceManager.getCreatedCount(PojoServerEndpoint.class));
            Assert.assertEquals(1, serverInstanceManager.getCreatedCount(ServerEncoder.class));
            Assert.assertEquals(0, serverInstanceManager.getLiveCount(PojoServerEndpoint.class));
            Assert.assertEquals(0, serverInstanceManager.getLiveCount(ServerEncoder.class));
        } finally {
            wsContainer.destroy();
        }
    }


    /*
     * The client session is created but the frame used to process the WebSocket protocol can not be created. The
     * client end point and the encoders must be released.
     */
    @Test
    public void testClientFrameCreationFailureReleasesEndpointAndEncoders() throws Exception {
        serverInstanceManager = new TesterInstanceManager();
        startServer(Config.class);

        TesterInstanceManager clientInstanceManager = new TesterInstanceManager();
        WsWebSocketContainer wsContainer = new WsWebSocketContainer();
        wsContainer.setInstanceManager(clientInstanceManager);
        // Invalid buffer size triggers a failure when the frame is created
        wsContainer.setDefaultMaxTextMessageBufferSize(-1);
        try {
            try {
                wsContainer.connectToServer(TesterProgrammaticEndpoint.class,
                        ClientEndpointConfig.Builder.create().encoders(List.of(ClientEncoder.class)).build(),
                        new URI("ws://localhost:" + getPort() + PATH_POJO));
                Assert.fail("Connection should have failed");
            } catch (IllegalArgumentException expected) {
                // Expected
            }

            Assert.assertEquals(1, clientInstanceManager.getCreatedCount(TesterProgrammaticEndpoint.class));
            Assert.assertEquals(1, clientInstanceManager.getCreatedCount(ClientEncoder.class));
            Assert.assertEquals(0, clientInstanceManager.getLiveCount(TesterProgrammaticEndpoint.class));
            Assert.assertEquals(0, clientInstanceManager.getLiveCount(ClientEncoder.class));
        } finally {
            wsContainer.destroy();
        }
    }


    /*
     * The POJO client end point is wrapped by the WebSocket implementation. The POJO, not the wrapper, must be
     * released when the session closes.
     */
    @Test
    public void testClientPojoEndpointReleasedOnClose() throws Exception {
        serverInstanceManager = new TesterInstanceManager();
        startServer(Config.class);

        TesterInstanceManager clientInstanceManager = new TesterInstanceManager();
        WsWebSocketContainer wsContainer = new WsWebSocketContainer();
        wsContainer.setInstanceManager(clientInstanceManager);
        try {
            Session wsSession = wsContainer.connectToServer(new TesterAnnotatedEndpoint(),
                    new URI("ws://localhost:" + getPort() + PATH_POJO));
            Assert.assertEquals(1, clientInstanceManager.getLiveCount(TesterAnnotatedEndpoint.class));

            wsSession.close();

            Assert.assertEquals(1, clientInstanceManager.getCreatedCount(TesterAnnotatedEndpoint.class));
            Assert.assertEquals(0, clientInstanceManager.getLiveCount(TesterAnnotatedEndpoint.class));
        } finally {
            wsContainer.destroy();
        }
    }


    /*
     * The server creates and releases the instances on its own threads. Wait until an instance of each class has been
     * created and every instance created has been released.
     */
    private static void waitForRelease(TesterInstanceManager instanceManager, Class<?>... classes)
            throws InterruptedException {
        // 10s should be plenty
        int count = 0;
        while (count < 100 && !isReleased(instanceManager, classes)) {
            Thread.sleep(100);
            count++;
        }
    }


    private static boolean isReleased(TesterInstanceManager instanceManager, Class<?>... classes) {
        for (Class<?> clazz : classes) {
            if (instanceManager.getCreatedCount(clazz) == 0 || instanceManager.getLiveCount(clazz) > 0) {
                return false;
            }
        }
        return true;
    }


    public static class Config extends WsContextListener {

        @Override
        public void contextInitialized(ServletContextEvent sce) {
            super.contextInitialized(sce);
            ServerContainer sc = (ServerContainer) sce.getServletContext()
                    .getAttribute(org.apache.tomcat.websocket.server.Constants.SERVER_CONTAINER_SERVLET_CONTEXT_ATTRIBUTE);
            try {
                sc.addEndpoint(ServerEndpointConfig.Builder.create(OnOpenFailureEndpoint.class, PATH_ON_OPEN_FAILURE)
                        .encoders(List.of(ServerEncoder.class)).build());
                sc.addEndpoint(PojoServerEndpoint.class);
            } catch (DeploymentException e) {
                throw new IllegalStateException(e);
            }
            // Use an instance manager that tracks the instances that have not been released
            ((WsWebSocketContainer) sc).setInstanceManager(serverInstanceManager);
        }
    }


    public static class OnOpenFailureEndpoint extends Endpoint {

        @Override
        public void onOpen(Session session, EndpointConfig config) {
            throw new IllegalStateException("Test");
        }
    }


    @ServerEndpoint(value = PATH_POJO, encoders = ServerEncoder.class)
    public static class PojoServerEndpoint {

        @OnMessage
        public String onMessage(String message) {
            return message;
        }
    }


    public static class ServerEncoder implements Encoder.Text<Long> {

        @Override
        public String encode(Long object) throws EncodeException {
            return object.toString();
        }
    }


    public static class ClientEncoder implements Encoder.Text<Long> {

        @Override
        public String encode(Long object) throws EncodeException {
            return object.toString();
        }
    }
}
