using System;
using System.Text.Json;
using System.Threading.Tasks;
using Xunit;

namespace Batchwatch.Tests;

/// <summary>
/// Klienten sender tider og tokental. Aldrig prompt, aldrig svar.
///
/// Og: output_tokens defaulter til null, ALDRIG 0. Nul er en maaling,
/// fravaer er ikke, og serveren prissaetter dem forskelligt med vilje -
/// output koster fem-seks gange saa meget som input, saa et default paa nul
/// giver en systematisk for lav besparelse uden at nogen kan se det.
/// </summary>
public class NoContentTests
{
    private const string HemmeligPrompt = "SECRET-PROMPT-kundens-journal-cpr-0101781234";
    private const string HemmeligtSvar = "SECRET-COMPLETION-diagnosen-er-fortrolig";

    private static (BatchwatchClient, OptagendeHandler) Klient()
    {
        var h = new OptagendeHandler();
        var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h, SpoolEnabled = false,
        });
        return (bw, h);
    }

    [Fact]
    public async Task Ingen_prompt_eller_svar_forlader_maskinen()
    {
        var (bw, h) = Klient();
        using (bw)
        {
            var prompt = HemmeligPrompt;          // brugerens data, i hans egen kode
            var svar = HemmeligtSvar;
            var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
            t.Done(outputTokens: svar.Split('-').Length);
            await bw.FlushAsync();

            var alt = h.AltViModtog();
            Assert.DoesNotContain(HemmeligPrompt, alt, StringComparison.Ordinal);
            Assert.DoesNotContain(HemmeligtSvar, alt, StringComparison.Ordinal);
            Assert.DoesNotContain(prompt, alt, StringComparison.Ordinal);

            // Positiv kontrol: optageren VIRKER. Uden den her ville testen
            // ovenfor ogsaa bestaa hvis klienten slet ikke havde sendt noget.
            Assert.Contains("gpt-5.6-sol", alt, StringComparison.Ordinal);
            Assert.Contains("9720", alt, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Kroppen_indeholder_kun_tilladte_felter()
    {
        var (bw, h) = Klient();
        using (bw)
        {
            var t = bw.Track("gpt-5.6-sol", inputTokens: 9720,
                             endpoint: "/v1/chat/completions");
            t.Done(outputTokens: 4519);
            await bw.FlushAsync();

            var kald = h.KaldTil("/v1/calls");
            Assert.NotEmpty(kald);                // ellers beviser testen intet
            foreach (var k in kald)
            {
                using var d = JsonDocument.Parse(k.Body);
                foreach (var felt in d.RootElement.EnumerateObject())
                {
                    Assert.True(BatchwatchClientTilgang.ErTilladt(felt.Name),
                                "ukendt felt sendt: " + felt.Name);
                }
            }
        }
    }

    [Fact]
    public async Task Output_tokens_er_null_naar_de_er_ukendte()
    {
        var (bw, h) = Klient();
        using (bw)
        {
            var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
            t.Done();                              // vi kender dem ikke
            await bw.FlushAsync();

            var patch = h.KaldTil("/v1/calls/c_", "PATCH");
            Assert.NotEmpty(patch);
            using var d = JsonDocument.Parse(patch[patch.Count - 1].Body);
            Assert.True(d.RootElement.TryGetProperty("output_tokens", out var v),
                        "feltet blev helt udeladt");
            Assert.Equal(JsonValueKind.Null, v.ValueKind);
        }
    }

    [Fact]
    public async Task Output_tokens_nul_bliver_sendt_som_nul()
    {
        // Nul er et gyldigt maalt tal. Vi maa ikke lave det om til fravaer.
        var (bw, h) = Klient();
        using (bw)
        {
            var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
            t.Done(outputTokens: 0);
            await bw.FlushAsync();

            var patch = h.KaldTil("/v1/calls/c_", "PATCH");
            using var d = JsonDocument.Parse(patch[patch.Count - 1].Body);
            Assert.Equal(0, d.RootElement.GetProperty("output_tokens").GetInt64());
        }
    }

    [Fact]
    public async Task Advice_udelader_output_tokens_naar_de_ikke_er_oplyst()
    {
        var (bw, h) = Klient();
        using (bw)
        {
            h.Svar["/v1/should-i-batch"] = "{\"verdict\":\"run_batch\"}";
            Assert.True(await bw.ShouldBatchAsync("gpt-5.6-sol",
                new AdviceOptions { MaxWait = "15m" }));

            var sti = h.KaldTil("/v1/should-i-batch")[0].Path;
            Assert.DoesNotContain("output_tokens", sti, StringComparison.Ordinal);
            Assert.Contains("max_wait=15m", sti, StringComparison.Ordinal);

            // Positiv kontrol paa selve query-bygningen.
            (await bw.AdviceAsync("gpt-5.6-sol", new AdviceOptions { OutputTokens = 4519 }))?.Dispose();
            var alle = h.KaldTil("/v1/should-i-batch");
            Assert.Contains("output_tokens=4519", alle[alle.Count - 1].Path,
                            StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Spoolet_maaling_har_ogsaa_null()
    {
        // Nullet skal ogsaa overleve turen over disken.
        var sti = Udstyr.TempSti();
        using var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = Udstyr.LukketPort(),
            Token = "tk_test",
            Timeout = TimeSpan.FromMilliseconds(500),
            SpoolPath = sti,
        });
        var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
        t.Done();
        await bw.FlushAsync();

        var poster = Udstyr.Linjer(sti);
        Assert.Single(poster);
        Assert.Equal(JsonValueKind.Null,
                     poster[0].RootElement.GetProperty("output_tokens").ValueKind);
    }
}

/// <summary>
/// Listen over tilladte felter er intern. Testen skal kunne se den uden at
/// den bliver en del af det offentlige API.
/// </summary>
internal static class BatchwatchClientTilgang
{
    public static bool ErTilladt(string felt) => BatchwatchClient.TilladteFelter.Contains(felt);
}
