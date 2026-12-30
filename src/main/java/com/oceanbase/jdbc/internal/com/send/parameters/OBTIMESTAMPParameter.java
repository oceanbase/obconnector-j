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
 *
 * Copyright (c) 2009-2011, Marcus Eriksson
 *
 * Redistribution and use in source and binary forms, with or without modification,
 * are permitted provided that the following conditions are met:
 * Redistributions of source code must retain the above copyright notice, this list
 * of conditions and the following disclaimer.
 *
 * Redistributions in binary form must reproduce the above copyright notice, this
 * list of conditions and the following disclaimer in the documentation and/or
 * other materials provided with the distribution.
 *
 * Neither the name of the driver nor the names of its contributors may not be
 * used to endorse or promote products derived from this software without specific
 * prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS  AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED.
 * IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT,
 * INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT
 * NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR
 * PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY,
 * WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY
 * OF SUCH DAMAGE.
 *
 */
package com.oceanbase.jdbc.internal.com.send.parameters;

import java.io.*;
import java.sql.*;
import java.text.*;
import java.util.*;

import com.oceanbase.jdbc.extend.datatype.TIMESTAMP;
import com.oceanbase.jdbc.internal.ColumnType;
import com.oceanbase.jdbc.internal.io.output.PacketOutputStream;

public class OBTIMESTAMPParameter implements Cloneable, ParameterHolder {

    private final SimpleDateFormat sdf                = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
    private final Timestamp        ts;
    private final TimeZone         timeZone;
    private final boolean          fractionalSeconds;
    private final boolean          isDate;
    /** Snapshot of the caller Calendar taken when the parameter is bound, never its live object. */
    private final Calendar         calendarSnapshot;

    private static final byte[]    LITERALS_TIMESTAMP = "timestamp ".getBytes();
    private static final int       ORACLE_TIME_SCALE  = 9;                                          // When serializing oracle time type , fixedly fill scale9 .

    /**
     * Constructor.
     *
     * @param ts timestamps
     * @param timeZone timeZone
     * @param fractionalSeconds must fractional Seconds be send to database.
     */
    public OBTIMESTAMPParameter(Timestamp ts, TimeZone timeZone, boolean fractionalSeconds) {
        this(ts, timeZone, fractionalSeconds, null, false);
    }

    public OBTIMESTAMPParameter(Timestamp ts, TimeZone timeZone, boolean fractionalSeconds,
                                boolean isDate) {
        this(ts, timeZone, fractionalSeconds, null, isDate);
    }

    /**
     * Constructor.
     *
     * @param ts timestamps
     * @param timeZone timeZone
     * @param fractionalSeconds must fractional Seconds be send to database.
     * @param calendar calendar given by the caller, decides the wall clock written for a TIMESTAMP
     *     without time zone; {@code null} keeps the {@code timeZone} behaviour
     * @param isDate whether the value is written as a date literal
     */
    public OBTIMESTAMPParameter(Timestamp ts, TimeZone timeZone, boolean fractionalSeconds,
                                Calendar calendar, boolean isDate) {
        this.ts = ts;
        this.timeZone = timeZone;
        this.fractionalSeconds = fractionalSeconds;
        this.isDate = isDate;
        // The binding is a snapshot: changing the caller Calendar afterwards must not change the
        // value that was already bound (oceanbase/obconnector-j#24).
        this.calendarSnapshot = calendar == null ? null : (Calendar) calendar.clone();
    }

    /**
     * Write timestamps to outputStream.
     *
     * @param pos the stream to write to
     */
    public void writeTo(final PacketOutputStream pos) throws IOException {
        sdf.setTimeZone(timeZone);

        //TO_DATE('2021-01-01 00:00:00', 'YYYY-MM-DD HH24:MI:SS')
        if (isDate) {
            pos.write("TO_DATE(".getBytes());
            pos.write(QUOTE);
            pos.write(sdf.format(ts).getBytes());
            pos.write(QUOTE);
            pos.write(",".getBytes());
            pos.write(QUOTE);
            pos.write("YYYY-MM-DD HH24:MI:SS".getBytes());
            pos.write(QUOTE);
            pos.write(")".getBytes());
        } else {
            // oracle literals
            // timestamp '2020-01-01 00:00:00.000'
            pos.write(LITERALS_TIMESTAMP);
            pos.write(QUOTE);
            pos.write(timestampLiteral().getBytes());
            pos.write(QUOTE);
        }
    }

    private String timestampLiteral() {
        if (calendarSnapshot == null) {
            return ts.toString();
        }
        Calendar wallClock = (Calendar) calendarSnapshot.clone();
        wallClock.setTimeInMillis(ts.getTime());
        int year = wallClock.get(Calendar.YEAR);
        if (wallClock.get(Calendar.ERA) == GregorianCalendar.BC) {
            year = -(year - 1);
        }
        String base = String.format(Locale.ROOT, "%04d-%02d-%02d %02d:%02d:%02d", year,
            wallClock.get(Calendar.MONTH) + 1, wallClock.get(Calendar.DAY_OF_MONTH),
            wallClock.get(Calendar.HOUR_OF_DAY), wallClock.get(Calendar.MINUTE),
            wallClock.get(Calendar.SECOND));
        int nanos = ts.getNanos();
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

    public int getApproximateTextProtocolLength() {
        return 27;
    }

    /**
     * Write data to socket in binary format.
     *
     * @param pos socket output stream
     * @throws IOException if socket error occur
     */
    public void writeBinary(final PacketOutputStream pos) throws IOException {
        // TIMESTAMPToBytes clears its Calendar, so keep the bound snapshot private.
        TIMESTAMP timestamp = calendarSnapshot == null ? new TIMESTAMP(ts)
            : new TIMESTAMP(ts, (Calendar) calendarSnapshot.clone());
        byte[] data = timestamp.getBytes();
        pos.write((byte) data.length);
        pos.write(data, 0, 11);
        pos.write((byte) ORACLE_TIME_SCALE);
    }

    public ColumnType getColumnType() {
        return ColumnType.TIMESTAMP_NANO;
    }

    @Override
    public String toString() {
        return "'" + timestampLiteral() + "'";
    }

    public boolean isNullData() {
        return false;
    }

    public boolean isLongData() {
        return false;
    }
}
