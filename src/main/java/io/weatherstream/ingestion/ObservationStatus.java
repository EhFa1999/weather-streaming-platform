package io.weatherstream.ingestion;

/** Whether an API response carries a new observation or repeats the previous one. */
public enum ObservationStatus {
    /** The API observation time differs from the last one seen for this city. */
    NEW,
    /** Same API observation time as the previous response: the data is a repeat, not a new observation. */
    REPEATED
}
