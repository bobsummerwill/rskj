/*
 * This file is part of RskJ
 * Copyright (C) 2026 RSK Labs Ltd.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Lesser General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */
package co.rsk.net.http;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SimpleHttpClientTest {

    @Test
    void non2xxResponseClosesErrorStreamAndDisconnectsConnection() throws IOException {
        HttpURLConnection connection = mock(HttpURLConnection.class);
        InputStream errorStream = spy(new ByteArrayInputStream("bad gateway".getBytes(StandardCharsets.UTF_8)));
        when(connection.getResponseCode()).thenReturn(502);
        when(connection.getResponseMessage()).thenReturn("Bad Gateway");
        when(connection.getErrorStream()).thenReturn(errorStream);

        SimpleHttpClient client = clientWithConnection(connection);

        HttpException exception = assertThrows(HttpException.class, () -> client.doGet("http://example.invalid/status"));

        assertEquals("Http request failed with code :  502 - Bad Gateway", exception.getMessage());
        verify(errorStream).close();
        verify(connection).disconnect();
    }

    @Test
    void successfulResponseClosesInputStreamAndDisconnectsConnection() throws Exception {
        HttpURLConnection connection = mock(HttpURLConnection.class);
        InputStream inputStream = spy(new ByteArrayInputStream("ok\nbody".getBytes(StandardCharsets.UTF_8)));
        when(connection.getResponseCode()).thenReturn(200);
        when(connection.getInputStream()).thenReturn(inputStream);

        SimpleHttpClient client = clientWithConnection(connection);

        assertEquals("okbody", client.doGet("http://example.invalid/ok"));
        verify(inputStream).close();
        verify(connection).disconnect();
    }

    @Test
    void ioFailureDisconnectsOpenedConnection() throws IOException {
        HttpURLConnection connection = mock(HttpURLConnection.class);
        when(connection.getResponseCode()).thenThrow(new IOException("read timed out"));

        SimpleHttpClient client = clientWithConnection(connection);

        assertThrows(HttpException.class, () -> client.doGet("http://example.invalid/timeout"));
        verify(connection).disconnect();
    }

    private static SimpleHttpClient clientWithConnection(HttpURLConnection connection) {
        return new SimpleHttpClient(1000) {
            @Override
            HttpURLConnection openConnection(String targetUrl) {
                return connection;
            }
        };
    }
}
