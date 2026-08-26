using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using Xunit;

namespace Batchwatch.Tests;

/// <summary>
/// Spoolen: maalinger gaar ikke tabt fordi netvaerket var nede.
///
/// Det er praecis naar det halter at maalingen er interessant, saa det er
/// ogsaa praecis der en klient uden spool taber det man ville have vidst.
/// </summary>
public class SpoolTests
{
    private static BatchwatchClient Nede(string sti) => new(new BatchwatchOptions
    {
        BaseUrl = Udstyr.LukketPort(),
        Token = "tk_test",
        Timeout = TimeSpan.FromMilliseconds(500),
        SpoolPath = sti,
    });

    [Fact]
    public async Task Maalingen_lander_paa_disken_naar_serveren_er_nede()
    {
        var sti = Udstyr.TempSti();
        using (var bw = Nede(sti))
        {
            var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
            t.Done(outputTokens: 4519);
            await bw.FlushAsync();
        }

        var poster = Udstyr.Linjer(sti);
        Assert.Single(poster);
        var p = poster[0].RootElement;
        // Hele maalingen skal vaere der - ellers kan /v1/calls/complete ikke
        // tage imod den senere.
        Assert.Equal("gpt-5.6-sol", p.GetProperty("model").GetString());
        Assert.Equal("openai", p.GetProperty("provider").GetString());
        Assert.Equal("batch", p.GetProperty("mode").GetString());
        Assert.Equal(9720, p.GetProperty("input_tokens").GetInt64());
        Assert.Equal(4519, p.GetProperty("output_tokens").GetInt64());
        Assert.Equal("completed", p.GetProperty("status").GetString());
        Assert.EndsWith("Z", p.GetProperty("started_at").GetString());
        Assert.EndsWith("Z", p.GetProperty("ended_at").GetString());
    }

    [Fact]
    public async Task Det_spoolede_bliver_sendt_senere()
    {
        var sti = Udstyr.TempSti();
        using (var nede = Nede(sti))
        {
            for (var i = 0; i < 3; i++)
            {
                var t = nede.Track("gpt-5.6-sol", inputTokens: 100);
                t.Done(outputTokens: 40);
            }
            await nede.FlushAsync();
        }
        Assert.Equal(3, Udstyr.Linjer(sti).Count);

        var h = new OptagendeHandler();
        using var oppe = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h, Token = "tk_test",
            SpoolPath = sti,
        });
        Assert.Equal(3, await oppe.FlushSpoolAsync());

        var kald = h.KaldTil("/v1/calls/complete", "POST");
        Assert.Single(kald);
        using var d = JsonDocument.Parse(kald[0].Body);
        Assert.Equal(JsonValueKind.Array, d.RootElement.ValueKind);
        Assert.Equal(3, d.RootElement.GetArrayLength());
        Assert.Equal("Bearer tk_test", kald[0].Headers["authorization"]);
        Assert.False(File.Exists(sti));
        Assert.False(File.Exists(sti + ".pending"));
    }

    [Fact]
    public async Task Fejlet_afsendelse_taber_ikke_noget()
    {
        var sti = Udstyr.TempSti();
        var s = new Spool(sti);
        s.Append(new Dictionary<string, object?> { ["model"] = "m", ["input_tokens"] = 1 });
        s.Append(new Dictionary<string, object?> { ["model"] = "m", ["input_tokens"] = 2 });

        using var bw = Nede(sti);
        Assert.Equal(0, await bw.FlushSpoolAsync());
        Assert.Equal(2, Udstyr.Linjer(sti + ".pending").Count);
        // ... og naeste forsoeg tager dem med igen.
        Assert.Equal(2, new Spool(sti).Size());
    }

    [Fact]
    public async Task Uden_token_spooles_der_ikke()
    {
        // /v1/calls/complete kraever en noegle. En fil vi aldrig kan sende
        // er ikke datasikring, det er en disklaek - saa lader vi den vaere.
        var sti = Udstyr.TempSti();
        using var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = Udstyr.LukketPort(),
            Timeout = TimeSpan.FromMilliseconds(500),
            SpoolPath = sti,
        });
        Assert.Null(bw.Spool);
        var t = bw.Track("gpt-5.6-sol", inputTokens: 10);
        t.Done(outputTokens: 5);
        await bw.FlushAsync();
        Assert.False(File.Exists(sti));
    }

    [Fact]
    public void Spoolen_har_et_loft()
    {
        // En uges nedbrud maa ikke fylde brugerens disk.
        var sti = Udstyr.TempSti();
        var s = new Spool(sti, maxBytes: 100);
        Assert.True(s.Append(new Dictionary<string, object?> { ["model"] = new string('m', 150) }));
        Assert.False(s.Append(new Dictionary<string, object?> { ["model"] = "endnu en" }));
        Assert.Single(Udstyr.Linjer(sti));
    }

    [Fact]
    public void Halv_linje_efter_nedbrud_koster_ikke_resten()
    {
        var sti = Udstyr.TempSti();
        var s = new Spool(sti);
        s.Append(new Dictionary<string, object?> { ["model"] = "a" });
        File.AppendAllText(sti, "{\"model\": \"b\", \"inp");     // nedbrud midt i
        s.Append(new Dictionary<string, object?> { ["model"] = "c" });

        var poster = s.Take();
        Assert.Equal(2, poster.Count);
        Assert.Contains("\"a\"", poster[0], StringComparison.Ordinal);
        Assert.Contains("\"c\"", poster[1], StringComparison.Ordinal);
    }

    [Fact]
    public void Samtidige_afslutninger_taber_ikke_maalinger()
    {
        /* Regressionstest paa en fejl der var der - fundet i
         * Python-klienten, hvor tre samtidige afslutninger gav to linjer:
         * "find enden af filen, skriv" er ikke atomart. */
        var sti = Udstyr.TempSti();
        var s = new Spool(sti);
        Parallel.For(0, 40, i =>
            s.Append(new Dictionary<string, object?>
            {
                ["model"] = "gpt-5.6-sol", ["input_tokens"] = i,
            }));

        var poster = Udstyr.Linjer(sti);
        Assert.Equal(40, poster.Count);
        var set = new HashSet<long>();
        foreach (var p in poster)
        {
            set.Add(p.RootElement.GetProperty("input_tokens").GetInt64());
        }
        Assert.Equal(40, set.Count);
    }

    [Fact]
    public async Task Toemmes_af_sig_selv_naar_netvaerket_kommer_tilbage()
    {
        /* Den bruger der aldrig kalder FlushSpoolAsync skal ogsaa faa sine
         * data afsted. Vi proever naar vi lige har haft et vellykket kald -
         * saa VED vi at netvaerket er oppe. */
        var sti = Udstyr.TempSti();
        new Spool(sti).Append(new Dictionary<string, object?>
        {
            ["provider"] = "openai", ["model"] = "gpt-5.6-sol", ["mode"] = "batch",
            ["input_tokens"] = 100, ["output_tokens"] = null, ["status"] = "completed",
            ["started_at"] = "2026-08-25T10:00:00Z", ["ended_at"] = "2026-08-25T10:04:00Z",
        });

        var h = new OptagendeHandler();
        using var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h, Token = "tk_test",
            SpoolPath = sti,
        });
        var t = bw.Track("gpt-5.6-sol", inputTokens: 10);
        t.Done(outputTokens: 5);
        await bw.FlushAsync();

        Assert.NotEmpty(h.KaldTil("/v1/calls/complete", "POST"));
        Assert.False(File.Exists(sti));
    }

    [Fact]
    public void Rens_smider_alt_udenfor_listen_vaek()
    {
        // Enhedstesten paa selve spaerren. Rens er det sted man peger paa
        // naar nogen spoerger hvordan vi ved at en prompt ikke kan slippe ud.
        var ud = BatchwatchClient.Rens(new Dictionary<string, object?>
        {
            ["model"] = "m",
            ["prompt"] = "SECRET-PROMPT",
            ["messages"] = "SECRET-COMPLETION",
            ["input_tokens"] = 5,
        });
        Assert.Equal(2, ud.Count);
        Assert.Equal("m", ud["model"]);
        Assert.Equal(5, ud["input_tokens"]);
    }
}
