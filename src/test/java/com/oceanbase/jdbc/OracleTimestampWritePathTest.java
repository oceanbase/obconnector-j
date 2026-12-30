/**
 *  OceanBase Client for Java
 *
 *  Copyright (c) 2021 OceanBase.
 *
 *  This library is free software; you can redistribute it and/or modify it under
 *  the terms of the GNU Lesser General Public License as published by the Free
 *  Software Foundation; either version 2.1 of the License, or (at your option)
 *  any later version.
 *
 *  This library is distributed in the hope that it will be useful, but
 *  WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 *  FITNESS FOR A PARTICULAR PURPOSE.  See the GNU Lesser General Public License
 *  for more details.
 *
 *  You should have received a copy of the GNU Lesser General Public License along
 *  with this library; if not, write to Monty Program Ab info@montyprogram.com.
 *
 *  This particular MariaDB Client for Java file is work
 *  derived from a Drizzle-JDBC. Drizzle-JDBC file which is covered by subject to
 *  the following copyright and notice provisions:
 *
 *  Copyright (c) 2009-2011, Marcus Eriksson
 *
 *  Redistribution and use in source and binary forms, with or without modification,
 *  are permitted provided that the following conditions are met:
 *  Redistributions of source code must retain the above copyright notice, this list
 *  of conditions and the following disclaimer.
 *
 *  Redistributions in binary form must reproduce the above copyright notice, this
 *  list of conditions and the following disclaimer in the documentation and/or
 *  other materials provided with the distribution.
 *
 *  Neither the name of the driver nor the names of its contributors may not be
 *  used to endorse or promote products derived from this software without specific
 *  prior written permission.
 *
 *  THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS  AND CONTRIBUTORS "AS IS"
 *  AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 *  WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED.
 *  IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT,
 *  INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT
 *  NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR
 *  PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY,
 *  WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 *  ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY
 *  OF SUCH DAMAGE.
 */
package com.oceanbase.jdbc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Locale;
import java.util.TimeZone;
import java.util.concurrent.locks.ReentrantLock;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.oceanbase.jdbc.internal.ColumnType;
import com.oceanbase.jdbc.internal.com.read.resultset.ColumnDefinition;
import com.oceanbase.jdbc.internal.com.send.ComStmtExecute;
import com.oceanbase.jdbc.internal.com.send.parameters.ParameterHolder;
import com.oceanbase.jdbc.internal.io.output.PacketOutputStream;
import com.oceanbase.jdbc.internal.io.output.StandardPacketOutputStream;
import com.oceanbase.jdbc.internal.protocol.Protocol;
import com.oceanbase.jdbc.internal.util.constant.HaMode;
import com.oceanbase.jdbc.internal.util.dao.ServerPrepareResult;
import com.oceanbase.jdbc.util.Options;

/** Oracle timestamp bindings and in-memory execution packets, without a database connection. */
public class OracleTimestampWritePathTest {

    private static final String ASIA_SHANGHAI    = "Asia/Shanghai";
    private static final String UTC              = "UTC";
    /** 2026-12-25T09:48:13.684Z, the instant reported in the issue. */
    private static final String REPORTED_INSTANT = "2026-12-25T09:48:13.684Z";
    private static final long   REPORTED_MILLIS  = 1798192093684L;

    /** Oracle TIMESTAMP binary layout: year(2) month day hour minute second nanos(4), scale byte. */
    private static final int    ORACLE_SCALE     = 9;

    private TimeZone            previousDefaultTz;

    @Before
    public void setUp() {
        previousDefaultTz = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone(ASIA_SHANGHAI));
    }

    @After
    public void tearDown() {
        TimeZone.setDefault(previousDefaultTz);
    }

    // ------------------------------------------------------------------
    // Text path (useServerPrepStmts = false, default)
    // ------------------------------------------------------------------

    @Test
    public void testTextUtcCalendarBindsUtcWallClock() throws Exception {
        String literal = textLiteral(reportedInstant(), utcCalendar(), false);
        assertEquals("2026-12-25 09:48:13.684", literal);
    }

    @Test
    public void testTextCalendarDecidesTheWallClock() throws Exception {
        Timestamp input = reportedInstant();
        String utc = textLiteral(input, utcCalendar(), false);
        String shanghai = textLiteral(input, shanghaiCalendar(), false);
        assertNotEquals("the Calendar must change the text binding", utc, shanghai);
        assertEquals("2026-12-25 09:48:13.684", utc);
        assertEquals("2026-12-25 17:48:13.684", shanghai);
    }

    @Test
    public void testTextZeroNanosWithCalendar() throws Exception {
        Timestamp input = Timestamp.from(Instant.parse("2026-12-25T09:48:13Z"));
        Calendar shared = utcCalendar();
        ParameterHolder first = boundHolder(input, shared, false);
        shared.setTimeZone(TimeZone.getTimeZone(ASIA_SHANGHAI));
        assertEquals("TO_DATE('2026-12-25 09:48:13','YYYY-MM-DD HH24:MI:SS')", sql(first));
        assertEquals("TO_DATE('2026-12-25 17:48:13','YYYY-MM-DD HH24:MI:SS')",
            sql(boundHolder(input, shared, false)));
    }

    @Test
    public void testTextNanosecondsAreKept() throws Exception {
        Timestamp input = Timestamp.from(Instant.parse("2026-12-25T09:48:13Z"));
        input.setNanos(123456789);
        assertEquals("2026-12-25 09:48:13.123456789", textLiteral(input, utcCalendar(), false));
    }

    @Test
    public void testTextAcrossMidnight() throws Exception {
        Timestamp nearMidnight = Timestamp.from(Instant.parse("2026-12-25T23:30:00.123Z"));
        assertEquals("2026-12-25 23:30:00.123", textLiteral(nearMidnight, utcCalendar(), false));
        assertEquals("2026-12-26 07:30:00.123", textLiteral(nearMidnight, shanghaiCalendar(), false));
    }

    @Test
    public void testTextNullWithCalendar() throws Exception {
        for (Calendar cal : new Calendar[] { utcCalendar(), shanghaiCalendar() }) {
            PreparedStatement statement = newStatement(false);
            statement.setTimestamp(1, reportedInstant(), cal);
            statement.setTimestamp(1, null, cal);
            ParameterHolder holder = parameter(statement);
            assertNotNull("parameter must exist", holder);
            assertTrue("null timestamp with Calendar must bind NULL", holder.isNullData());
        }
    }

    @Test
    public void testTextCallerCalendarIsNotMutated() throws Exception {
        Timestamp input = reportedInstant();
        Calendar cal = utcCalendar();
        cal.setTimeInMillis(0L);
        long millis = cal.getTimeInMillis();
        String zone = cal.getTimeZone().getID();
        textLiteral(input, cal, false);
        assertEquals("driver must not move the caller Calendar", millis, cal.getTimeInMillis());
        assertEquals("driver must not change the caller Calendar zone", zone,
            cal.getTimeZone().getID());
    }

    @Test
    public void testTextCalendarChangedAfterBind() throws Exception {
        Timestamp input = reportedInstant();
        String untouchedUtc = textLiteral(input, utcCalendar(), false);
        String untouchedShanghai = textLiteral(input, shanghaiCalendar(), false);

        PreparedStatement statement = newStatement(false);
        Calendar shared = utcCalendar();
        statement.setTimestamp(1, input, shared);
        shared.setTimeZone(TimeZone.getTimeZone(ASIA_SHANGHAI));

        // The binding is a snapshot taken at setTimestamp: the first value keeps its UTC wall
        // clock even though the Calendar object was changed afterwards.
        String first = serialize(parameter(statement));
        assertEquals("the binding made before the change must keep its UTC wall clock",
            untouchedUtc, first);

        // Re-binding with the same object takes the Calendar's current (Asia/Shanghai) zone.
        statement.setTimestamp(1, input, shared);
        String second = serialize(parameter(statement));
        assertEquals("re-binding must take the Calendar's current zone", untouchedShanghai,
            second);
        assertNotEquals("the two bindings must differ", first, second);
    }

    // ------------------------------------------------------------------
    // Binary path (useServerPrepStmts = true)
    // ------------------------------------------------------------------

    @Test
    public void testBinaryUtcCalendarWritesUtcFields() throws Exception {
        byte[] fields = binaryFields(reportedInstant(), utcCalendar());
        assertOracleTimestamp(fields, 2026, 12, 25, 9, 48, 13, 684000000);
    }

    @Test
    public void testBinaryCalendarDecidesTheFields() throws Exception {
        Timestamp input = reportedInstant();
        byte[] utc = binaryFields(input, utcCalendar());
        byte[] shanghai = binaryFields(input, shanghaiCalendar());
        assertFalse("the Calendar must change the binary fields",
            Arrays.equals(utc, shanghai));
        assertOracleTimestamp(utc, 2026, 12, 25, 9, 48, 13, 684000000);
        assertOracleTimestamp(shanghai, 2026, 12, 25, 17, 48, 13, 684000000);
    }

    @Test
    public void testBinaryZeroNanosWritesCalendarFields() throws Exception {
        Timestamp input = Timestamp.from(Instant.parse("2026-12-25T09:48:13Z"));
        Calendar shared = utcCalendar();
        ParameterHolder first = boundHolder(input, shared, true);
        shared.setTimeZone(TimeZone.getTimeZone(ASIA_SHANGHAI));
        assertDateTime(first, 9);
        assertDateTime(boundHolder(input, shared, true), 17);
    }

    @Test
    public void testWholeSecondsWithoutCalendarKeepDateEncoding() throws Exception {
        Timestamp input = Timestamp.from(Instant.parse("2026-12-25T09:48:13Z"));
        // The text formatter uses the JVM default. The protocol stub supplies UTC for binary.
        assertEquals("TO_DATE('2026-12-25 17:48:13','YYYY-MM-DD HH24:MI:SS')",
            sql(boundHolder(input, null, false)));
        assertDateTime(boundHolder(input, null, true), 9);
    }

    private static void assertDateTime(ParameterHolder holder, int hour) throws Exception {
        assertEquals(ColumnType.DATETIME, holder.getColumnType());
        byte[] raw = payload(holder, true);
        assertEquals(12, raw.length);
        assertEquals(11, raw[0]);
        assertEquals(2026, (raw[1] & 0xff) | ((raw[2] & 0xff) << 8));
        assertEquals(12, raw[3]);
        assertEquals(25, raw[4]);
        assertEquals(hour, raw[5]);
        assertEquals(48, raw[6]);
        assertEquals(13, raw[7]);
        for (int i = 8; i < raw.length; i++) {
            assertEquals(0, raw[i]);
        }
    }

    @Test
    public void testBinaryNanosecondsAreKept() throws Exception {
        Timestamp input = Timestamp.from(Instant.parse("2026-12-25T09:48:13Z"));
        input.setNanos(123456789);
        assertOracleTimestamp(binaryFields(input, utcCalendar()), 2026, 12, 25, 9, 48, 13,
            123456789);
    }

    @Test
    public void testBinaryAcrossMidnight() throws Exception {
        Timestamp nearMidnight = Timestamp.from(Instant.parse("2026-12-25T23:30:00.123Z"));
        assertOracleTimestamp(binaryFields(nearMidnight, utcCalendar()), 2026, 12, 25, 23, 30, 0, 123000000);
        assertOracleTimestamp(binaryFields(nearMidnight, shanghaiCalendar()), 2026, 12, 26, 7, 30,
            0, 123000000);
    }

    @Test
    public void testBinaryCallerCalendarIsNotMutated() throws Exception {
        Timestamp input = reportedInstant();
        Calendar cal = utcCalendar();
        cal.setTimeInMillis(0L);
        long millis = cal.getTimeInMillis();
        String zone = cal.getTimeZone().getID();
        binaryFields(input, cal);
        assertEquals("driver must not move the caller Calendar", millis, cal.getTimeInMillis());
        assertEquals("driver must not change the caller Calendar zone", zone,
            cal.getTimeZone().getID());
    }

    /** Same contract as the text case, evaluated for the binary serialization. */
    @Test
    public void testBinaryCalendarChangedAfterBind() throws Exception {
        Timestamp input = reportedInstant();
        byte[] untouchedShanghai = binaryFields(input, shanghaiCalendar());
        byte[] untouchedUtc = binaryFields(input, utcCalendar());

        PreparedStatement statement = newStatement(true);
        Calendar shared = utcCalendar();
        statement.setTimestamp(1, input, shared);
        shared.setTimeZone(TimeZone.getTimeZone(ASIA_SHANGHAI));

        byte[] first = binaryOf(parameter(statement));
        assertTrue("the binding made before the change must keep its UTC fields",
            Arrays.equals(untouchedUtc, first));

        statement.setTimestamp(1, input, shared);
        byte[] second = binaryOf(parameter(statement));
        assertTrue("re-binding must take the Calendar's current zone", Arrays.equals(
            untouchedShanghai, second));
        assertFalse("the two bindings must differ", Arrays.equals(first, second));
    }

    @Test
    public void testExecutePacketUsesUtcTimestamp() throws Exception {
        ParameterHolder holder = boundHolder(reportedInstant(), utcCalendar(), true);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        Options options = new Options();
        ColumnType[] types = new ColumnType[1];
        ComStmtExecute.send(new StandardPacketOutputStream(bytes, 1, options, null), 1,
            new ParameterHolder[] { holder }, 1, types, (byte) 0, oracleModeProtocol(options));
        assertEquals(ColumnType.TIMESTAMP_NANO, types[0]);
        byte[] packet = bytes.toByteArray();
        assertTimestampAt(packet, packet.length - TIMESTAMP_BYTES, 9);
    }

    @Test
    public void testArrayBindingKeepsTimeZoneOfEachBatchEntry() throws Exception {
        JDBC4ServerPreparedStatement statement = (JDBC4ServerPreparedStatement) newStatement(true);
        Calendar shared = utcCalendar();
        statement.setTimestamp(1, reportedInstant(), shared);
        statement.addBatch();
        shared.setTimeZone(TimeZone.getTimeZone(ASIA_SHANGHAI));
        statement.setTimestamp(1, reportedInstant(), shared);
        statement.addBatch();
        assertEquals(2, statement.parametersList.size());

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        Options options = new Options();
        ComStmtExecute.sendArrayBinding(new StandardPacketOutputStream(bytes, 1, options, null),
            1, statement.parametersList, 2, 1, new ColumnType[1], (byte) 0, oracleModeProtocol(options));
        byte[] packet = bytes.toByteArray();
        assertTimestampAt(packet, packet.length - 2 * TIMESTAMP_BYTES, 9);
        assertTimestampAt(packet, packet.length - TIMESTAMP_BYTES, 17);
    }

    // One length byte, eleven data bytes and one scale byte.
    private static final int TIMESTAMP_BYTES = 13;

    private static void assertTimestampAt(byte[] packet, int offset, int hour) {
        assertEquals(12, packet[offset]);
        assertEquals(ORACLE_SCALE, packet[offset + 12]);
        assertOracleTimestamp(Arrays.copyOfRange(packet, offset + 1, offset + 12), 2026, 12, 25,
            hour, 48, 13, 684000000);
    }

    // ------------------------------------------------------------------
    // Normal behaviour: no Calendar keeps the JVM default zone
    // ------------------------------------------------------------------

    @Test
    public void testNoCalendarControlText() throws Exception {
        Timestamp input = reportedInstant();
        String literal = textLiteral(input, null, false);
        assertEquals("no Calendar: the literal must be the JVM wall clock",
            timestampAt(input, TimeZone.getDefault()), literal);
        assertEquals("no Calendar: no second offset", input.getTime(),
            Timestamp.valueOf(literal).getTime());
    }

    @Test
    public void testNoCalendarControlBinary() throws Exception {
        Timestamp input = reportedInstant();
        LocalDateTime wallClock = LocalDateTime.ofInstant(input.toInstant(),
            TimeZone.getDefault().toZoneId());
        assertOracleTimestamp(binaryFields(input, null), wallClock.getYear(),
            wallClock.getMonthValue(), wallClock.getDayOfMonth(), wallClock.getHour(),
            wallClock.getMinute(), wallClock.getSecond(), input.getNanos());
    }

    // ------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------

    private static Calendar utcCalendar() {
        return Calendar.getInstance(TimeZone.getTimeZone(UTC), Locale.ROOT);
    }

    private static Calendar shanghaiCalendar() {
        return Calendar.getInstance(TimeZone.getTimeZone(ASIA_SHANGHAI), Locale.ROOT);
    }

    private static Timestamp reportedInstant() {
        Timestamp timestamp = Timestamp.from(Instant.parse(REPORTED_INSTANT));
        assertEquals("precondition: the reported instant", REPORTED_MILLIS, timestamp.getTime());
        return timestamp;
    }

    /** {@code yyyy-MM-dd HH:mm:ss[.f]} of {@code instant} in {@code zone}, driver formatting rules. */
    private static String timestampAt(Timestamp instant, TimeZone zone) {
        LocalDateTime wallClock = LocalDateTime.ofInstant(instant.toInstant(), zone.toZoneId());
        String base = String.format(Locale.ROOT, "%04d-%02d-%02d %02d:%02d:%02d",
            wallClock.getYear(), wallClock.getMonthValue(), wallClock.getDayOfMonth(),
            wallClock.getHour(), wallClock.getMinute(), wallClock.getSecond());
        int nanos = instant.getNanos();
        if (nanos == 0) {
            return base + ".0";
        }
        String fraction = String.format(Locale.ROOT, "%09d", nanos);
        int end = fraction.length();
        while (end > 1 && fraction.charAt(end - 1) == '0') {
            end--;
        }
        return base + "." + fraction.substring(0, end);
    }

    private static void assertOracleTimestamp(byte[] fields, int year, int month, int day,
                                              int hour, int minute, int second, int nanos) {
        assertNotNull("binary payload", fields);
        assertEquals("payload length", 11, fields.length);
        assertEquals("year high", (year / 100) & 0xff, fields[0] & 0xff);
        assertEquals("year low", year % 100, fields[1] & 0xff);
        assertEquals("month", month, fields[2] & 0xff);
        assertEquals("day", day, fields[3] & 0xff);
        assertEquals("hour", hour, fields[4] & 0xff);
        assertEquals("minute", minute, fields[5] & 0xff);
        assertEquals("second", second, fields[6] & 0xff);
        int stored = (fields[7] & 0xff) | (fields[8] & 0xff) << 8 | (fields[9] & 0xff) << 16
                     | (fields[10] & 0xff) << 24;
        assertEquals("nanos", nanos, stored);
    }

    /** Text literal produced by the driver for this binding. */
    private static String textLiteral(Timestamp timestamp, Calendar cal, boolean serverPrep)
                                                                                          throws Exception {
        PreparedStatement statement = newStatement(serverPrep);
        if (cal == null) {
            statement.setTimestamp(1, timestamp);
        } else {
            statement.setTimestamp(1, timestamp, cal);
        }
        return serialize(parameter(statement));
    }

    /** The 11 Oracle TIMESTAMP bytes the driver writes in the binary path. */
    private static byte[] binaryFields(Timestamp timestamp, Calendar cal) throws Exception {
        return binaryOf(boundHolder(timestamp, cal, true));
    }

    private static ParameterHolder boundHolder(Timestamp timestamp, Calendar cal,
                                               boolean serverPrep) throws Exception {
        PreparedStatement statement = newStatement(serverPrep);
        if (cal == null) {
            statement.setTimestamp(1, timestamp);
        } else {
            statement.setTimestamp(1, timestamp, cal);
        }
        return parameter(statement);
    }

    private static ParameterHolder parameter(PreparedStatement statement) {
        if (statement instanceof JDBC4ServerPreparedStatement) {
            // A server prepared statement keeps its parameters in its own holder map.
            ParameterHolder[] holders = ((JDBC4ServerPreparedStatement) statement).getParameters();
            assertTrue("server statement must hold the bound parameter", holders.length >= 1);
            return holders[0];
        }
        return ((BasePrepareStatement) statement).getParameters()[0];
    }

    private static String serialize(ParameterHolder holder) throws IOException, SQLException {
        String text = sql(holder);
        int first = text.indexOf('\'');
        int last = text.lastIndexOf('\'');
        assertNotNull("parameter did not write a quoted literal: " + text, first >= 0
                                                                        && last > first
                                                                        ? text : null);
        return text.substring(first + 1, last);
    }

    private static byte[] binaryOf(ParameterHolder holder) throws IOException, SQLException {
        assertFalse("a null parameter has no binary payload", holder.isNullData());
        byte[] raw = payload(holder, true);
        assertEquals(TIMESTAMP_BYTES, raw.length);
        int length = raw[0] & 0xff;
        assertEquals("the driver writes the 12 Oracle TIMESTAMP bytes, then the scale", 12, length);
        byte[] fields = new byte[11];
        System.arraycopy(raw, 1, fields, 0, 11);
        assertEquals("scale byte", ORACLE_SCALE, raw[12] & 0xff);
        return fields;
    }

    /**
     * A real prepared statement whose protocol path matches {@code serverPrep}: the client
     * statement (text protocol) or the server prepared statement, whose execution loop in
     * {@code ComStmtExecute} is the one that calls {@code writeBinary}. The server statement is
     * created without contacting a server: the stand-in protocol answers the prepare handshake.
     */
    private static PreparedStatement newStatement(boolean serverPrep) throws SQLException {
        Options options = new Options();
        options.useFractionalSeconds = true;
        options.useServerPrepStmts = serverPrep;
        Protocol protocol = oracleModeProtocol(options);
        OceanBaseConnection connection = new OceanBaseConnection(protocol);
        String sql = "SELECT CAST(? AS TIMESTAMP) FROM DUAL";
        if (serverPrep) {
            return new ServerSidePreparedStatement(false, connection, sql,
                ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY,
                Statement.NO_GENERATED_KEYS, null);
        }
        return connection.clientPrepareStatement(sql, Statement.NO_GENERATED_KEYS);
    }

    /** Oracle-mode {@link Protocol} stand-in used only to hold parameters. */
    private static Protocol oracleModeProtocol(Options options) throws SQLException {
        final ServerPrepareResult prepared = new ServerPrepareResult(
            "SELECT CAST(? AS TIMESTAMP) FROM DUAL", 1, new ColumnDefinition[0],
            new ColumnDefinition[] { ColumnDefinition.create("ts", ColumnType.TIMESTAMP_NANO,
                true, "UTF-8", options) }, null);
        final ReentrantLock lock = new ReentrantLock();
        return (Protocol) Proxy.newProxyInstance(Protocol.class.getClassLoader(),
            new Class<?>[] { Protocol.class }, (proxy, method, args) -> {
                String name = method.getName();
                if ("isOracleMode".equals(name)) {
                    return Boolean.TRUE;
                }
                if ("noBackslashEscapes".equals(name)) {
                    return Boolean.FALSE;
                }
                if ("getOptions".equals(name)) {
                    return options;
                }
                if ("getEncoding".equals(name)) {
                    return "utf8";
                }
                if ("getLock".equals(name)) {
                    return lock;
                }
                if ("getTimeZone".equals(name) || "getServerTimeZone".equals(name)) {
                    return TimeZone.getTimeZone(UTC);
                }
                if ("isTZTablesImported".equals(name) || "sessionStateAware".equals(name)) {
                    return Boolean.FALSE;
                }
                if ("versionGreaterOrEqual".equals(name)) {
                    return Boolean.FALSE;
                }
                if ("getServerThreadId".equals(name)) {
                    return 0L;
                }
                if ("prepare".equals(name)) {
                    return prepared;
                }
                if ("getUrlParser".equals(name)) {
                    return urlParser(options);
                }
                if ("toString".equals(name)) {
                    return "oracle-mode-test-protocol";
                }
                if ("hashCode".equals(name)) {
                    return System.identityHashCode(proxy);
                }
                if ("equals".equals(name)) {
                    return proxy == args[0];
                }
                Class<?> returnType = method.getReturnType();
                if (returnType == boolean.class) {
                    return Boolean.FALSE;
                }
                if (returnType == int.class) {
                    return 0;
                }
                if (returnType == long.class) {
                    return 0L;
                }
                return null;
            });
    }

    /** A real {@link UrlParser} so the prepared statement can describe its columns. */
    private static UrlParser urlParser(Options options) throws SQLException {
        return new UrlParser("test", java.util.Collections.singletonList(
            new HostAddress("127.0.0.1", 2881)), options, HaMode.SEQUENTIAL);
    }

    private static String sql(ParameterHolder holder) throws IOException, SQLException {
        return new String(payload(holder, false), StandardCharsets.UTF_8);
    }

    private static byte[] payload(ParameterHolder holder, boolean binary)
        throws IOException, SQLException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        PacketOutputStream stream = new StandardPacketOutputStream(bytes, 1, new Options(), null);
        stream.startPacket(0);
        if (binary) {
            holder.writeBinary(stream);
        } else {
            holder.writeTo(stream);
        }
        stream.flush();
        return Arrays.copyOfRange(bytes.toByteArray(), stream.initialPacketPos(), bytes.size());
    }
}
