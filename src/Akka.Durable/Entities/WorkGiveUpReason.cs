namespace Akka.Durable;

/// <summary>Why recorded work ended without an acknowledgement.</summary>
public enum WorkGiveUpReason
{
    /// <summary>The work's <c>@while</c> guard returned false.</summary>
    GuardRejected,

    /// <summary>The time for another try was later than <c>notAfter</c>.</summary>
    DeadlineExpired,

    /// <summary>The last permitted try failed or asked to retry.</summary>
    RetriesExhausted,

    /// <summary>
    /// The last permitted try started, and its result never arrived: it timed out, or the process stopped before
    /// the result was applied. The service may have done the work. Check with the service before you treat it as failed.
    /// </summary>
    OutcomeUnknown,
}
