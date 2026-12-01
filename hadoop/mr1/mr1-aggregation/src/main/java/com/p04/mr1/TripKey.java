package com.p04.mr1;

import org.apache.hadoop.io.WritableComparable;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Objects;

/**
 * Composite key used by MR1.
 *
 * Key fields:
 * - PULocationID
 * - Date (yyyy-MM-dd)
 * - Hour (0-23)
 */
public class TripKey implements WritableComparable<TripKey> {

    private int puLocationID;
    private String date;
    private int hour;

    // Required by Hadoop serialization
    public TripKey() {
    }

    public TripKey(int puLocationID, String date, int hour) {
        this.puLocationID = puLocationID;
        this.date = date;
        this.hour = hour;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(puLocationID);
        out.writeUTF(date);
        out.writeInt(hour);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        puLocationID = in.readInt();
        date = in.readUTF();
        hour = in.readInt();
    }

    @Override
    public int compareTo(TripKey other) {

        int comparison = Integer.compare(
                this.puLocationID,
                other.puLocationID
        );

        if (comparison != 0) {
            return comparison;
        }

        comparison = this.date.compareTo(other.date);

        if (comparison != 0) {
            return comparison;
        }

        return Integer.compare(this.hour, other.hour);
    }

    @Override
    public boolean equals(Object obj) {

        if (this == obj) {
            return true;
        }

        if (!(obj instanceof TripKey)) {
            return false;
        }

        TripKey other = (TripKey) obj;

        return puLocationID == other.puLocationID
                && hour == other.hour
                && Objects.equals(date, other.date);
    }

    @Override
    public int hashCode() {
        return Objects.hash(puLocationID, date, hour);
    }

    @Override
    public String toString() {
        return puLocationID + "\t" + date + "\t" + hour;
    }

    // Getters

    public int getPULocationID() {
        return puLocationID;
    }

    public String getDate() {
        return date;
    }

    public int getHour() {
        return hour;
    }
}