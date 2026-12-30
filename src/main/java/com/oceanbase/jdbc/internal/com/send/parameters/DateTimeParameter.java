/**
 * OceanBase Client for Java
 * <p>
 * Copyright (c) 2012-2014 Monty Program Ab.
 * Copyright (c) 2015-2020 MariaDB Corporation Ab.
 * Copyright (c) 2021 OceanBase.
 * <p>
 * This library is free software; you can redistribute it and/or modify it under
 * the terms of the GNU Lesser General Public License as published by the Free
 * Software Foundation; either version 2.1 of the License, or (at your option)
 * any later version.
 * <p>
 * This library is distributed in the hope that it will be useful, but
 * WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.  See the GNU Lesser General Public License
 * for more details.
 * <p>
 * You should have received a copy of the GNU Lesser General Public License along
 * with this library; if not, write to Monty Program Ab info@montyprogram.com.
 * <p>
 * This particular MariaDB Client for Java file is work
 * derived from a Drizzle-JDBC. Drizzle-JDBC file which is covered by subject to
 * the following copyright and notice provisions:
 * <p>
 * Copyright (c) 2009-2011, Marcus Eriksson
 * <p>
 * Redistribution and use in source and binary forms, with or without modification,
 * are permitted provided that the following conditions are met:
 * Redistributions of source code must retain the above copyright notice, this list
 * of conditions and the following disclaimer.
 * <p>
 * Redistributions in binary form must reproduce the above copyright notice, this
 * list of conditions and the following disclaimer in the documentation and/or
 * other materials provided with the distribution.
 * <p>
 * Neither the name of the driver nor the names of its contributors may not be
 * used to endorse or promote products derived from this software without specific
 * prior written permission.
 * <p>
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
 */
package com.oceanbase.jdbc.internal.com.send.parameters;

import java.io.IOException;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.util.Calendar;
import java.util.TimeZone;

import com.oceanbase.jdbc.internal.ColumnType;
import com.oceanbase.jdbc.internal.io.output.PacketOutputStream;

public class DateTimeParameter implements Cloneable, ParameterHolder {

    private final Timestamp ts;
    private final TimeZone  timeZone;
    private final boolean   fractionalSeconds;
    private final boolean   isDate;
    private final boolean   useCalendarZone;

    /**
     * Constructor.
     *  @param ts timestamps
     * @param timeZone timeZone
     * @param fractionalSeconds must fractional Seconds be send to database.
     * @param isDate
     */
    public DateTimeParameter(Timestamp ts, TimeZone timeZone, boolean fractionalSeconds,
                             boolean isDate) {
        this(ts, timeZone, fractionalSeconds, isDate, null);
    }

    public DateTimeParameter(Timestamp ts, TimeZone timeZone, boolean fractionalSeconds,
                             boolean isDate, Calendar calendar) {
        this.ts = ts;
        this.useCalendarZone = calendar != null;
        this.timeZone = calendar == null ? timeZone : (TimeZone) calendar.getTimeZone().clone();
        this.fractionalSeconds = fractionalSeconds;
        this.isDate = isDate;
    }

    /**
     * Write timestamps to outputStream.
     *
     * @param pos the stream to write to
     */
    public void writeTo(final PacketOutputStream pos) throws IOException {
        SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");

        // Without an explicit Calendar, TO_DATE keeps using the JVM default zone.
        if (!isDate || useCalendarZone) {
            sdf.setTimeZone(timeZone);
        }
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
            pos.write(QUOTE);
            pos.write(sdf.format(ts).getBytes());
            int microseconds = ts.getNanos() / 1000;
            if (microseconds > 0 && fractionalSeconds) {
                pos.write('.');
                int factor = 100000;
                while (microseconds > 0) {
                    int dig = microseconds / factor;
                    pos.write('0' + dig);
                    microseconds -= dig * factor;
                    factor /= 10;
                }
            }

            pos.write(QUOTE);
        }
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
        Calendar calendar = Calendar.getInstance(timeZone);
        calendar.setTimeInMillis(ts.getTime());

        pos.write((byte) (fractionalSeconds ? 11 : 7)); // length

        pos.writeShort((short) calendar.get(Calendar.YEAR));
        pos.write((byte) ((calendar.get(Calendar.MONTH) + 1) & 0xff));
        pos.write((byte) (calendar.get(Calendar.DAY_OF_MONTH) & 0xff));
        pos.write((byte) calendar.get(Calendar.HOUR_OF_DAY));
        pos.write((byte) calendar.get(Calendar.MINUTE));
        pos.write((byte) calendar.get(Calendar.SECOND));
        if (fractionalSeconds) {
            pos.writeInt(ts.getNanos() / 1000);
        }
    }

    public ColumnType getColumnType() {
        return ColumnType.DATETIME;
    }

    @Override
    public String toString() {
        return "'" + ts.toString() + "'";
    }

    public boolean isNullData() {
        return false;
    }

    public boolean isLongData() {
        return false;
    }
}
