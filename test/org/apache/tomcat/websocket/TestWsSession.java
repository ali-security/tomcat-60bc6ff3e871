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

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;

import jakarta.websocket.ClientEndpointConfig;
import jakarta.websocket.CloseReason;
import jakarta.websocket.CloseReason.CloseCodes;
import jakarta.websocket.DeploymentException;
import jakarta.websocket.EncodeException;
import jakarta.websocket.Encoder;
import jakarta.websocket.Endpoint;
import jakarta.websocket.EndpointConfig;
import jakarta.websocket.SendHandler;
import jakarta.websocket.SendResult;
import jakarta.websocket.Session;
import jakarta.websocket.server.ServerEndpointConfig;

import org.junit.Assert;
import org.junit.Test;

import org.apache.tomcat.InstanceManager;

public class TestWsSession {

    @Test
    public void testAppendCloseReasonWithTruncation01() {
        doTestAppendCloseReasonWithTruncation(100);
    }


    @Test
    public void testAppendCloseReasonWithTruncation02() {
        doTestAppendCloseReasonWithTruncation(119);
    }


    @Test
    public void testAppendCloseReasonWithTruncation03() {
        doTestAppendCloseReasonWithTruncation(120);
    }


    @Test
    public void testAppendCloseReasonWithTruncation04() {
        doTestAppendCloseReasonWithTruncation(121);
    }


    @Test
    public void testAppendCloseReasonWithTruncation05() {
        doTestAppendCloseReasonWithTruncation(122);
    }


    @Test
    public void testAppendCloseReasonWithTruncation06() {
        doTestAppendCloseReasonWithTruncation(123);
    }


    @Test
    public void testAppendCloseReasonWithTruncation07() {
        doTestAppendCloseReasonWithTruncation(124);
    }


    @Test
    public void testAppendCloseReasonWithTruncation08() {
        doTestAppendCloseReasonWithTruncation(125);
    }


    @Test
    public void testAppendCloseReasonWithTruncation09() {
        doTestAppendCloseReasonWithTruncation(150);
    }


    private void doTestAppendCloseReasonWithTruncation(int reasonLength) {
        StringBuilder reason = new StringBuilder(reasonLength);
        for (int i = 0; i < reasonLength; i++) {
            reason.append('a');
        }

        ByteBuffer buf = ByteBuffer.allocate(256);

        WsSession.appendCloseReasonWithTruncation(buf, reason.toString());

        // Check the position and contents
        if (reasonLength <= 123) {
            Assert.assertEquals(reasonLength, buf.position());
            for (int i = 0; i < reasonLength; i++) {
                Assert.assertEquals('a', buf.get(i));
            }
        } else {
            // Must have been truncated
            Assert.assertEquals(123, buf.position());
            for (int i = 0; i < 120; i++) {
                Assert.assertEquals('a', buf.get(i));
            }
            Assert.assertEquals(0xE2, buf.get(120) & 0xFF);
            Assert.assertEquals(0x80, buf.get(121) & 0xFF);
            Assert.assertEquals(0xA6, buf.get(122) & 0xFF);
        }
    }


    /*
     * The server end point instance can not be created. The encoders created for the session must be released.
     */
    @Test
    public void testServerEndpointCreationFailureReleasesEncoders() throws Exception {
        TesterInstanceManager instanceManager = new TesterInstanceManager();
        ServerEndpointConfig sec = ServerEndpointConfig.Builder.create(TesterEndpoint.class, "/test")
                .encoders(List.of(TesterEncoder.class)).configurator(new TesterFailingConfigurator(false)).build();

        try {
            createServerSession(instanceManager, sec);
            Assert.fail("Session creation should have failed");
        } catch (IllegalStateException expected) {
            // Expected
        }

        Assert.assertEquals(1, instanceManager.getCreatedCount(TesterEncoder.class));
        Assert.assertEquals(0, instanceManager.getLiveCount(TesterEncoder.class));
    }


    /*
     * The server end point instance can not be created (checked exception). The encoders created for the session must
     * be released.
     */
    @Test
    public void testServerEndpointCreationFailureCheckedReleasesEncoders() throws Exception {
        TesterInstanceManager instanceManager = new TesterInstanceManager();
        ServerEndpointConfig sec = ServerEndpointConfig.Builder.create(TesterEndpoint.class, "/test")
                .encoders(List.of(TesterEncoder.class)).configurator(new TesterFailingConfigurator(true)).build();

        try {
            createServerSession(instanceManager, sec);
            Assert.fail("Session creation should have failed");
        } catch (DeploymentException expected) {
            // Expected
        }

        Assert.assertEquals(1, instanceManager.getCreatedCount(TesterEncoder.class));
        Assert.assertEquals(0, instanceManager.getLiveCount(TesterEncoder.class));
    }


    /*
     * The client end point instance can not be obtained. The encoders created for the session must be released.
     */
    @Test
    public void testClientEndpointCreationFailureReleasesEncoders() throws Exception {
        TesterInstanceManager instanceManager = new TesterInstanceManager();
        ClientEndpointConfig cec = ClientEndpointConfig.Builder.create().encoders(List.of(TesterEncoder.class)).build();
        ClientEndpointHolder clientEndpointHolder = new ClientEndpointHolder() {

            @Override
            public String getClassName() {
                return TesterEndpoint.class.getName();
            }

            @Override
            public Endpoint getInstance(InstanceManager im) throws DeploymentException {
                throw new IllegalStateException("Test");
            }
        };

        try {
            createClientSession(instanceManager, clientEndpointHolder, cec);
            Assert.fail("Session creation should have failed");
        } catch (IllegalStateException expected) {
            // Expected
        }

        Assert.assertEquals(1, instanceManager.getCreatedCount(TesterEncoder.class));
        Assert.assertEquals(0, instanceManager.getLiveCount(TesterEncoder.class));
    }


    /*
     * An encoder fails to initialise. All the encoders created for the session, including the one that failed, must be
     * released.
     */
    @Test
    public void testEncoderInitFailureReleasesEncoders() throws Exception {
        TesterInstanceManager instanceManager = new TesterInstanceManager();
        ClientEndpointConfig cec = ClientEndpointConfig.Builder.create()
                .encoders(List.of(TesterEncoder.class, TesterInitFailureEncoder.class)).build();

        try {
            createClientSession(instanceManager, new EndpointHolder(new TesterEndpoint()), cec);
            Assert.fail("Session creation should have failed");
        } catch (IllegalStateException expected) {
            // Expected
        }

        Assert.assertEquals(1, instanceManager.getCreatedCount(TesterEncoder.class));
        Assert.assertEquals(1, instanceManager.getCreatedCount(TesterInitFailureEncoder.class));
        Assert.assertEquals(0, instanceManager.getLiveCount(TesterEncoder.class));
        Assert.assertEquals(0, instanceManager.getLiveCount(TesterInitFailureEncoder.class));
    }


    /*
     * The connection was never fully established so the close message can not be sent. Closing the session must still
     * release the end point and the encoders.
     */
    @Test
    public void testCloseImmediatelyReleasesEndpointAndEncoders() throws Exception {
        TesterInstanceManager instanceManager = new TesterInstanceManager();
        ClientEndpointConfig cec = ClientEndpointConfig.Builder.create().encoders(List.of(TesterEncoder.class)).build();
        TesterEndpoint endpoint = new TesterEndpoint();
        TesterRemoteEndpoint remoteEndpoint = new TesterRemoteEndpoint();

        WsSession wsSession = new WsSession(new EndpointHolder(endpoint), remoteEndpoint,
                createContainer(instanceManager), Collections.emptyList(), null, Collections.emptyMap(), false, cec);

        Assert.assertEquals(1, instanceManager.getLiveCount(TesterEndpoint.class));
        Assert.assertEquals(1, instanceManager.getLiveCount(TesterEncoder.class));

        wsSession.closeImmediately(new CloseReason(CloseCodes.CLOSED_ABNORMALLY, "Test"));

        Assert.assertFalse(wsSession.isOpen());
        Assert.assertTrue(endpoint.isClosed());
        Assert.assertTrue(remoteEndpoint.isClosed());
        Assert.assertEquals(0, instanceManager.getLiveCount(TesterEndpoint.class));
        Assert.assertEquals(0, instanceManager.getLiveCount(TesterEncoder.class));

        // A second call must be a NO-OP
        wsSession.closeImmediately(new CloseReason(CloseCodes.CLOSED_ABNORMALLY, "Test"));
        Assert.assertEquals(1, TesterEncoder.getDestroyCount(cec));
    }


    private static WsWebSocketContainer createContainer(InstanceManager instanceManager) {
        WsWebSocketContainer container = new WsWebSocketContainer();
        container.setInstanceManager(instanceManager);
        return container;
    }


    private static WsSession createServerSession(InstanceManager instanceManager, ServerEndpointConfig sec)
            throws DeploymentException {
        return new WsSession(new TesterRemoteEndpoint(), createContainer(instanceManager), null, null, null, null, null,
                Collections.emptyList(), null, Collections.emptyMap(), false, sec);
    }


    private static WsSession createClientSession(InstanceManager instanceManager,
            ClientEndpointHolder clientEndpointHolder, ClientEndpointConfig cec) throws DeploymentException {
        return new WsSession(clientEndpointHolder, new TesterRemoteEndpoint(), createContainer(instanceManager),
                Collections.emptyList(), null, Collections.emptyMap(), false, cec);
    }


    public static class TesterEndpoint extends Endpoint {

        private volatile boolean closed = false;

        @Override
        public void onOpen(Session session, EndpointConfig config) {
            // NO-OP
        }

        @Override
        public void onClose(Session session, CloseReason closeReason) {
            closed = true;
        }

        public boolean isClosed() {
            return closed;
        }
    }


    public static class TesterEncoder implements Encoder.Text<String> {

        private static final String DESTROY_COUNT_KEY = "TesterEncoderDestroyCount";

        private EndpointConfig endpointConfig;

        @Override
        public void init(EndpointConfig endpointConfig) {
            this.endpointConfig = endpointConfig;
        }

        @Override
        public String encode(String object) throws EncodeException {
            return object;
        }

        @Override
        public void destroy() {
            if (endpointConfig != null) {
                endpointConfig.getUserProperties().merge(DESTROY_COUNT_KEY, Integer.valueOf(1),
                        (a, b) -> Integer.valueOf(((Integer) a).intValue() + ((Integer) b).intValue()));
            }
        }

        public static int getDestroyCount(EndpointConfig endpointConfig) {
            Object count = endpointConfig.getUserProperties().get(DESTROY_COUNT_KEY);
            return count == null ? 0 : ((Integer) count).intValue();
        }
    }


    public static class TesterInitFailureEncoder implements Encoder.Text<Integer> {

        @Override
        public void init(EndpointConfig endpointConfig) {
            throw new IllegalStateException("Test");
        }

        @Override
        public String encode(Integer object) throws EncodeException {
            return object.toString();
        }
    }


    public static class TesterFailingConfigurator extends ServerEndpointConfig.Configurator {

        private final boolean checked;

        public TesterFailingConfigurator(boolean checked) {
            this.checked = checked;
        }

        @Override
        public <T> T getEndpointInstance(Class<T> clazz) throws InstantiationException {
            if (checked) {
                throw new InstantiationException("Test");
            }
            throw new IllegalStateException("Test");
        }
    }


    private static class TesterRemoteEndpoint extends WsRemoteEndpointImplBase {

        private final ReentrantLock lock = new ReentrantLock();
        private volatile boolean closed = false;

        @Override
        protected void doWrite(SendHandler handler, long blockingWriteTimeoutExpiry, ByteBuffer... data) {
            for (ByteBuffer buffer : data) {
                buffer.position(buffer.limit());
            }
            handler.onResult(new SendResult(getSession()));
        }

        @Override
        protected boolean isMasked() {
            return false;
        }

        @Override
        protected void doClose() {
            closed = true;
        }

        @Override
        protected ReentrantLock getLock() {
            return lock;
        }

        public boolean isClosed() {
            return closed;
        }
    }
}
