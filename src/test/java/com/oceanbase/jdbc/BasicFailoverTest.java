/*
 *
 * OceanBase Client for Java
 *
 * Copyright (c) 2021 OceanBase.
 *
 * This library is free software; you can redistribute it and/or modify it under
 * the terms of the GNU Lesser General Public License as published by the Free
 * Software Foundation; either version 2.1 of the License, or (at your option)
 * any later version.
 *
 * This library is distributed in the hope that it will be useful, but
 * WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.  See the GNU Lesser General Public License
 * for more details.
 */
package com.oceanbase.jdbc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Properties;

import javax.net.SocketFactory;

import org.junit.Test;

public class BasicFailoverTest {
    private static final String REFUSED = "127.0.0.1:2881";
    private static final String TIMEOUT = "127.0.0.1:2882";
    private static final String HEALTHY = "127.0.0.1:2883";
    private static final String DENIED = "127.0.0.1:2884";

    private Connection connect(String addresses) throws SQLException {
        Properties options = new Properties();
        options.setProperty("socketFactory", TestSocketFactory.class.getName());
        // Skip session queries so the socket only needs to supply the login exchange.
        options.setProperty("connectProxy", "true");
        return new Driver().connect("jdbc:oceanbase://" + addresses + "/", options);
    }

    @Test
    public void retriesAfterConnectionRefused() throws SQLException {
        try (Connection connection = connect(REFUSED + "," + HEALTHY)) {
            assertFalse(connection.isClosed());
        }
    }

    @Test
    public void retriesAfterConnectTimeout() throws SQLException {
        try (Connection connection = connect(TIMEOUT + "," + HEALTHY)) {
            assertFalse(connection.isClosed());
        }
    }

    @Test
    public void stopsAfterFirstSuccess() throws SQLException {
        try (Connection connection = connect(HEALTHY + ",127.0.0.1:2885")) {
            assertFalse(connection.isClosed());
        }
    }

    @Test
    public void reportsLastFailureWhenAllAddressesFail() {
        SQLException e = assertThrows(SQLException.class, () -> connect(REFUSED + "," + TIMEOUT));
        assertEquals("08000", e.getSQLState());
        assertTrue(e.getCause() instanceof SocketTimeoutException);
        assertTrue(e.getMessage().contains("2881"));
        assertTrue(e.getMessage().contains("2882"));
    }

    @Test
    public void preservesSingleHostFailure() {
        SQLException e = assertThrows(SQLException.class, () -> connect(REFUSED));
        assertEquals("08000", e.getSQLState());
        assertTrue(e.getCause() instanceof ConnectException);
        assertTrue(e.getMessage().contains("HostAddress{host='127.0.0.1', port=2881"));
    }

    @Test
    public void preservesLoginErrorAfterConnectFailure() {
        SQLException e = assertThrows(SQLException.class, () -> connect(REFUSED + "," + DENIED));
        assertEquals("28000", e.getSQLState());
        assertEquals(1045, e.getErrorCode());
    }

    private static class TestSocket extends Socket {
        private int port;

        @Override
        public void connect(SocketAddress endpoint, int timeout) throws IOException {
            port = ((InetSocketAddress) endpoint).getPort();
            switch (port) {
                case 2881:
                    close();
                    throw new ConnectException("Connection refused");
                case 2882:
                    close();
                    throw new SocketTimeoutException("Connect timed out");
                case 2883:
                case 2884:
                    return;
                default:
                    throw new AssertionError("Unexpected connection to " + endpoint);
            }
        }

        @Override
        public InputStream getInputStream() throws IOException {
            ByteArrayOutputStream packets = new ByteArrayOutputStream();
            // Protocol 10 greeting with a four-byte packet header and connection ID 1.
            packets.write(new byte[] { 0, 0, 0, 0, 10 });
            packets.write("5.7.25-OceanBase_CE-v4.2.1.0".getBytes(StandardCharsets.US_ASCII));
            packets.write(new byte[] { 0, 1, 0, 0, 0 });
            packets.write("12345678".getBytes(StandardCharsets.US_ASCII));
            // Filler, capabilities, charset, status, upper capabilities and auth data length.
            packets.write(new byte[] { 0, 7, (byte) 0xa2, 45, 2, 0, 8, 0, 21 });
            packets.write(new byte[10]);
            packets.write("abcdefghijkl\0mysql_native_password\0".getBytes(StandardCharsets.US_ASCII));
            int length = packets.size() - 4;
            // Authentication response (sequence 2): access denied or OK.
            if (port == 2884) {
                packets.write(new byte[] { 15, 0, 0, 2, -1, 21, 4 });
                packets.write("#28000denied".getBytes(StandardCharsets.US_ASCII));
            } else {
                packets.write(new byte[] { 7, 0, 0, 2, 0, 0, 0, 2, 0, 0, 0 });
            }
            byte[] data = packets.toByteArray();
            data[0] = (byte) length;
            return new ByteArrayInputStream(data);
        }

        @Override
        public OutputStream getOutputStream() {
            return new ByteArrayOutputStream();
        }
    }

    public static class TestSocketFactory extends SocketFactory {
        @Override
        public Socket createSocket() {
            return new TestSocket();
        }

        @Override
        public Socket createSocket(String host, int port) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Socket createSocket(InetAddress host, int port) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Socket createSocket(String host, int port, InetAddress localHost, int localPort) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Socket createSocket(InetAddress host, int port, InetAddress localHost, int localPort) {
            throw new UnsupportedOperationException();
        }
    }
}
