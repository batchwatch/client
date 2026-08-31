// Partial completion (#180): landed / failed / expired, mapped by custom_id.
//
// A real batch is not binary. A job of 20,000 requests comes back with some
// landed, some failed per-request, and some never returned before the 24h expiry
// - and the gap between "the job completed" and "all 20,000 came back" is where
// silent data loss lives. job.split() separates the three, mapped to the caller's
// own objects by custom_id (never by index), and retry_failed() resubmits only
// the failed subset, once. Ports clients/python/tests/test_partial_completion.py.
#include <algorithm>
#include <memory>
#include <string>
#include <vector>

#include "batchwatch/client.hpp"
#include "harness.hpp"

using namespace batchwatch;
using namespace bwtest;

namespace {

// A provider batch output line is {custom_id, response|error}. These build the
// three shapes the card names.
Handle ok_line(const std::string& cid, const std::string& value = "ok") {
    return json::make_object({
        {"custom_id", Value::str(cid)},
        {"response", json::make_object({{"status_code", Value::integer(200)},
                                        {"body", Value::str(value)}})},
        {"error", Value::null()},
    });
}

Handle err_line(const std::string& cid, const std::string& msg = "boom") {
    return json::make_object({
        {"custom_id", Value::str(cid)},
        {"response", Value::null()},
        {"error", json::make_object({{"message", Value::str(msg)}})},
    });
}

Handle http_err_line(const std::string& cid, int code = 500) {
    return json::make_object({
        {"custom_id", Value::str(cid)},
        {"response", json::make_object({{"status_code", Value::integer(code)}})},
        {"error", Value::null()},
    });
}

Handle dummy_handle(const std::string& status = "completed") {
    return json::make_object({{"id", Value::str("batch_partial")},
                              {"status", Value::str(status)}});
}

// A submitted job holding a dummy handle, ready to split(). No p50, no deadline.
std::shared_ptr<Batchwatch> make_bw(FakeServer& s) {
    return Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
}

BatchJob make_job(std::shared_ptr<Batchwatch> bw, const Handle& handle) {
    auto job = bw->batch("gpt-5.6-sol",
        BatchOpts().use_p50_cadence(false).poll([](const Handle&) { return true; })
            .on_deadline([]() { return json::Value::str("SYNC"); }));
    job.submit([handle]() { return handle; });
    return job;
}

std::vector<std::string> sorted_ids(const std::vector<std::string>& v) {
    std::vector<std::string> out = v;
    std::sort(out.begin(), out.end());
    return out;
}

bool ids_eq(const std::vector<std::string>& a, std::initializer_list<std::string> b) {
    std::vector<std::string> sa = sorted_ids(a);
    std::vector<std::string> sb(b);
    std::sort(sb.begin(), sb.end());
    return sa == sb;
}

}  // namespace

// ---------------------------------------------------------- shape 1: fully landed

BW_TEST(fully_landed_is_complete) {
    FakeServer s;
    auto bw = make_bw(s);
    auto job = make_job(bw, dummy_handle());

    std::vector<std::string> submitted = {"r-1", "r-2", "r-3"};
    std::vector<Handle> results = {ok_line("r-1"), ok_line("r-2"), ok_line("r-3")};

    BatchResult res = job.split(results, submitted);
    BW_ASSERT(res.landed() == 3, "landed count wrong");
    BW_ASSERT(res.failed() == 0, "failed count wrong");
    BW_ASSERT(res.expired() == 0, "expired count wrong");
    BW_ASSERT(res.complete(), "a fully-landed batch was not complete");
    BW_ASSERT(ids_eq(res.landed_ids(), {"r-1", "r-2", "r-3"}), "landed ids wrong");
}

// ------------------------------------------------ shape 2: partial per-request fail

BW_TEST(partial_with_per_request_failures_splits_landed_from_failed) {
    FakeServer s;
    auto bw = make_bw(s);
    auto job = make_job(bw, dummy_handle());

    std::vector<std::string> submitted = {"r-1", "r-2", "r-3", "r-4"};
    std::vector<Handle> results = {ok_line("r-1"), err_line("r-2"),
                                   http_err_line("r-3", 429), ok_line("r-4")};

    BatchResult res = job.split(results, submitted);
    BW_ASSERT(res.landed() == 2, "landed count wrong");
    BW_ASSERT(res.failed() == 2, "failed count wrong");
    BW_ASSERT(res.expired() == 0, "expired count wrong");
    BW_ASSERT(ids_eq(res.landed_ids(), {"r-1", "r-4"}), "landed ids wrong");
    BW_ASSERT(ids_eq(res.failed_ids(), {"r-2", "r-3"}), "failed ids wrong (429 must count as failed)");
    BW_ASSERT(!res.complete(), "a job with failures reported complete");
}

// ------------------------------------------------------ shape 3: expired outstanding

BW_TEST(expired_with_work_outstanding_is_never_complete) {
    FakeServer s;
    auto bw = make_bw(s);
    auto job = make_job(bw, dummy_handle());

    std::vector<std::string> submitted = {"r-1", "r-2", "r-3", "r-4", "r-5"};
    // Only 1-3 came back before the 24h cutoff; 4 and 5 are outstanding.
    std::vector<Handle> results = {ok_line("r-1"), ok_line("r-2"), err_line("r-3")};

    BatchResult res = job.split(results, submitted);
    BW_ASSERT(res.landed() == 2, "landed count wrong");
    BW_ASSERT(res.failed() == 1, "failed count wrong");
    BW_ASSERT(res.expired() == 2, "expired count wrong");
    BW_ASSERT(ids_eq(res.expired_ids(), {"r-4", "r-5"}), "expired ids wrong");
    BW_ASSERT(!res.complete(), "an expired job reported as complete - silent loss");
    BW_ASSERT(res.total() == 5, "the split lost requests: total != 5");
}

// ------------------------------------------------------------------- ordering (DoD 2)

BW_TEST(out_of_order_results_map_to_the_right_caller_objects) {
    FakeServer s;
    auto bw = make_bw(s);
    auto job = make_job(bw, dummy_handle());

    std::vector<std::string> submitted = {"alpha", "beta", "gamma"};
    // Results come back in a DIFFERENT order, each body naming its true owner.
    std::vector<Handle> results = {
        ok_line("gamma", "BODY-FOR-GAMMA"),
        ok_line("alpha", "BODY-FOR-ALPHA"),
        ok_line("beta", "BODY-FOR-BETA"),
    };

    BatchResult res = job.split(results, submitted);

    // The map-back is by id: each caller object gets ITS body, not the one that
    // happened to sit at its submit index.
    auto body_of = [&](const std::string& id) -> std::string {
        const Handle* h = res.result_for(id);
        BW_ASSERT(h != nullptr, "result_for(" + id + ") was null");
        const json::Value* resp = h->get("response");
        BW_ASSERT(resp != nullptr, "no response on the mapped line");
        const json::Value* body = resp->get("body");
        BW_ASSERT(body != nullptr && body->as_str(), "no body on the mapped line");
        return *body->as_str();
    };
    BW_ASSERT(body_of("alpha") == "BODY-FOR-ALPHA", "alpha mapped to the wrong body");
    BW_ASSERT(body_of("beta") == "BODY-FOR-BETA", "beta mapped to the wrong body");
    BW_ASSERT(body_of("gamma") == "BODY-FOR-GAMMA", "gamma mapped to the wrong body");

    // The zip-by-index bug would map submitted[0]=alpha to results[0]=gamma's body.
    BW_ASSERT(body_of("alpha") != "BODY-FOR-GAMMA",
              "zip-by-index mapping: alpha got gamma's result");
}

// -------------------------------------------------------- retry_failed (DoD 3)

BW_TEST(retry_failed_resubmits_only_the_failed_subset) {
    FakeServer s;
    auto bw = make_bw(s);
    auto job = make_job(bw, dummy_handle());

    std::vector<std::string> submitted = {"r-1", "r-2", "r-3"};
    std::vector<Handle> results = {ok_line("r-1"), err_line("r-2"), err_line("r-3")};
    BatchResult res = job.split(results, submitted);

    std::vector<std::string> got;
    auto resubmit = [&](const std::vector<std::string>& failed_ids) {
        got = failed_ids;
        return dummy_handle();
    };

    auto child = job.retry_failed(resubmit, &res);
    BW_ASSERT(child != nullptr, "retry_failed returned no child");
    BW_ASSERT(ids_eq(got, {"r-2", "r-3"}), "retried the wrong subset");
    BW_ASSERT(std::find(got.begin(), got.end(), "r-1") == got.end(),
              "retried a request that landed");
}

BW_TEST(retry_failed_is_idempotent_two_calls_one_retry) {
    FakeServer s;
    auto bw = make_bw(s);
    auto job = make_job(bw, dummy_handle());

    std::vector<std::string> submitted = {"r-1", "r-2", "r-3"};
    std::vector<Handle> results = {ok_line("r-1"), err_line("r-2"), err_line("r-3")};
    BatchResult res = job.split(results, submitted);

    int calls = 0;
    auto resubmit = [&](const std::vector<std::string>&) {
        ++calls;
        return dummy_handle();
    };

    auto first = job.retry_failed(resubmit, &res);
    auto second = job.retry_failed(resubmit, &res);

    BW_ASSERT(calls == 1, "retry_failed submitted more than once");
    BW_ASSERT(first == second, "a second retry_failed made a different child");
}

BW_TEST(retry_failed_with_nothing_failed_is_a_no_op) {
    FakeServer s;
    auto bw = make_bw(s);
    auto job = make_job(bw, dummy_handle());

    std::vector<std::string> submitted = {"r-1", "r-2"};
    std::vector<Handle> results = {ok_line("r-1"), ok_line("r-2")};
    BatchResult res = job.split(results, submitted);

    int calls = 0;
    auto resubmit = [&](const std::vector<std::string>&) {
        ++calls;
        return dummy_handle();
    };

    auto child = job.retry_failed(resubmit, &res);
    BW_ASSERT(child == nullptr, "a clean batch produced a retry child");
    BW_ASSERT(calls == 0, "submitted an empty retry batch");
}

BW_TEST(a_different_failure_set_is_a_different_retry) {
    FakeServer s;
    auto bw = make_bw(s);
    auto job = make_job(bw, dummy_handle());

    BatchResult res_a = job.split({ok_line("r-1"), err_line("r-2")}, {"r-1", "r-2"});
    BatchResult res_b = job.split({err_line("r-3"), err_line("r-4")}, {"r-3", "r-4"});

    int calls = 0;
    auto resubmit = [&](const std::vector<std::string>&) {
        ++calls;
        return dummy_handle();
    };

    job.retry_failed(resubmit, &res_a);
    job.retry_failed(resubmit, &res_b);
    BW_ASSERT(calls == 2, "a different failure set was wrongly deduped");
}

// ------------------------------------------------- handle-status fallback (coarse)

BW_TEST(split_from_handle_status_when_no_lines_are_given) {
    FakeServer s;
    auto bw = make_bw(s);
    auto job = make_job(bw, dummy_handle("expired"));

    BatchResult res = job.split();  // no results, no custom_ids
    BW_ASSERT(res.expired() == 1, "an expired handle was not all-expired");
    BW_ASSERT(res.landed() == 0, "an expired handle reported a landed request");
    BW_ASSERT(!res.complete(), "an expired handle reported complete");
}

BW_TEST(split_from_a_completed_handle_is_landed) {
    FakeServer s;
    auto bw = make_bw(s);
    auto job = make_job(bw, dummy_handle("completed"));

    BatchResult res = job.split();
    BW_ASSERT(res.landed() == 1, "a completed handle was not all-landed");
    BW_ASSERT(res.complete(), "a completed handle was not complete");
}

// --------------------------------------------------------------- no payload leak

BW_TEST(split_and_retry_never_send_the_payload) {
    FakeServer s;
    auto bw = make_bw(s);
    auto job = make_job(bw, dummy_handle());

    std::vector<std::string> submitted = {"r-1", "r-2"};
    std::vector<Handle> results = {ok_line("r-1", "SECRET-RESULT-BODY"), err_line("r-2")};
    BatchResult res = job.split(results, submitted);

    auto resubmit = [&](const std::vector<std::string>&) {
        volatile const char* secret = "SECRET-RETRY-PROMPT";
        (void)secret;
        return dummy_handle();
    };

    auto child = job.retry_failed(resubmit, &res);
    BW_ASSERT(child != nullptr, "no retry child to resolve");
    // Resolve the child so it actually contacts batchwatch (reports the outcome
    // of the retried batch) - that is the path a leak would ride out on.
    child->result();
    bw->flush();

    std::string received = s.everything_we_received();
    BW_ASSERT(received.find("SECRET-RESULT-BODY") == std::string::npos,
              "a landed result body leaked to the server");
    BW_ASSERT(received.find("SECRET-RETRY-PROMPT") == std::string::npos,
              "the retry payload leaked to the server");
    // positive control: resolving the child DID report a job outcome for the
    // model, so batchwatch was genuinely called - the test is not vacuous.
    BW_ASSERT(received.find("gpt-5.6-sol") != std::string::npos,
              "positive control failed - nothing was sent at all");
}
