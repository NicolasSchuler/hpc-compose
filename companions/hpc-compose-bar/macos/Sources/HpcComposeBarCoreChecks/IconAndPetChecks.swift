import AppKit
import Foundation
import HpcComposeBarCore

/// Rasterizes one icon at `scale` into premultiplied RGBA with y pointing down.
func rasterize(scale: Int, _ draw: (CGContext) -> Void) -> [UInt8] {
    let side = 18 * scale
    var pixels = [UInt8](repeating: 0, count: side * side * 4)
    pixels.withUnsafeMutableBytes { raw in
        guard let ctx = CGContext(
            data: raw.baseAddress,
            width: side,
            height: side,
            bitsPerComponent: 8,
            bytesPerRow: side * 4,
            space: CGColorSpaceCreateDeviceRGB(),
            bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
        ) else { return }
        ctx.translateBy(x: 0, y: CGFloat(side))
        ctx.scaleBy(x: CGFloat(scale), y: -CGFloat(scale))
        draw(ctx)
    }
    return pixels
}

/// Alpha of the pixel containing point `(x, y)` (in points).
func alpha(_ pixels: [UInt8], scale: Int, _ x: Double, _ y: Double) -> UInt8 {
    let side = 18 * scale
    return pixels[(Int(y * Double(scale)) * side + Int(x * Double(scale))) * 4 + 3]
}

func icon(
    _ attention: VisualAttention,
    _ freshness: Freshness,
    pet: Bool = false,
    pose: PetPose = .rest,
    blink: PetBlinkFrame? = nil,
    scale: Int = 2
) -> [UInt8] {
    rasterize(scale: scale) { ctx in
        MenuBarIconRenderer.draw(in: ctx, attention: attention, freshness: freshness, pet: pet, blink: blink, pose: pose)
    }
}

/// `--icon-sheet OUT.png [--icon-scale N] [--appearance dark]`: every chip and
/// pet state plus all poses, for side-by-side review with `hpc-compose-bar
/// icon` SVGs. Rows are the chip in each freshness (live, stale, offline,
/// sign-in), Batch likewise, then the poses and one blink from working to
/// healthy. `scale` is pixels per point (4 unless given; 1 and 2 are what a
/// menu bar shows), and `dark` draws white ink on a dark bar instead of black
/// on white.
public func writeIconSheet(to url: URL, scale: Int, dark: Bool) throws {
    let attentions: [VisualAttention] = [.none, .healthy, .progressing, .degraded, .actionRequired, .completed]
    var rows: [[(CGContext) -> Void]] = []
    for pet in [false, true] {
        for freshness in Freshness.allCases {
            rows.append(attentions.map { attention in
                { ctx in MenuBarIconRenderer.draw(in: ctx, attention: attention, freshness: freshness, pet: pet) }
            })
        }
    }
    for attention in [VisualAttention.healthy, .actionRequired] {
        rows.append(PetPose.allCases.map { pose in
            { ctx in MenuBarIconRenderer.draw(in: ctx, attention: attention, freshness: .live, pet: true, pose: pose) }
        })
    }
    let blink: [(VisualAttention, PetBlinkFrame?)] = [
        (.progressing, nil), (.progressing, .squashOld), (.healthy, .closedNew),
        (.healthy, .squashNew), (.healthy, nil),
    ]
    rows.append(blink.map { attention, frame in
        { ctx in MenuBarIconRenderer.draw(in: ctx, attention: attention, freshness: .live, pet: true, blink: frame) }
    })
    let margin = 2 * scale
    let cell = 18 * scale + 2 * margin
    let cols = rows.map(\.count).max() ?? 7
    let width = cell * cols
    let height = cell * rows.count
    guard let ctx = CGContext(
        data: nil,
        width: width,
        height: height,
        bitsPerComponent: 8,
        bytesPerRow: 0,
        space: CGColorSpaceCreateDeviceRGB(),
        bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue
    ) else { throw CocoaError(.fileWriteUnknown) }
    ctx.setFillColor(CGColor(gray: dark ? 0.12 : 1, alpha: 1))
    ctx.fill(CGRect(x: 0, y: 0, width: width, height: height))
    ctx.translateBy(x: 0, y: CGFloat(height))
    ctx.scaleBy(x: 1, y: -1)
    for (r, row) in rows.enumerated() {
        for (c, draw) in row.enumerated() {
            ctx.saveGState()
            ctx.translateBy(x: CGFloat(c * cell + margin), y: CGFloat(r * cell + margin))
            ctx.scaleBy(x: CGFloat(scale), y: CGFloat(scale))
            // Template images take the bar's ink: recolour what was drawn.
            ctx.beginTransparencyLayer(auxiliaryInfo: nil)
            draw(ctx)
            if dark {
                ctx.setBlendMode(.sourceIn)
                ctx.setFillColor(CGColor(gray: 1, alpha: 1))
                ctx.fill(CGRect(x: 0, y: 0, width: 18, height: 18))
            }
            ctx.endTransparencyLayer()
            ctx.restoreGState()
        }
    }
    guard let image = ctx.makeImage(),
          let png = NSBitmapImageRep(cgImage: image).representation(using: .png, properties: [:])
    else { throw CocoaError(.fileWriteUnknown) }
    try png.write(to: url)
}

/// Regression checks for the 48 base icons, 13 expressive pet poses, pixel-level
/// badge/freshness legibility at 1x/2x, reactive `PetState` priority, and `GoodNews`.
@MainActor
func runIconAndPetChecks() throws -> Int {
    var rendered = 0
    for attention in VisualAttention.allCases {
        for freshness in Freshness.allCases {
            for pet in [false, true] {
                let image = MenuBarIconRenderer.render(attention: attention, freshness: freshness, pet: pet, blink: pet ? .squashOld : nil)
                check(image.isTemplate && image.size == NSSize(width: 18, height: 18), "template 18x18")
                check(image.accessibilityDescription?.contains("hpc-compose") == true, "accessibility description")
                rendered += 1
            }
            for pose in PetPose.allCases {
                let image = MenuBarIconRenderer.render(attention: attention, freshness: freshness, pet: true, pose: pose)
                check(image.isTemplate && image.accessibilityDescription?.contains(pose.rawValue) == true, "pose \(pose)")
            }
        }
    }
    check(rendered == 48, "48 base icons, got \(rendered)")

    let opaque: UInt8 = 230
    let clear: UInt8 = 25
    let live = icon(.healthy, .live, scale: 1)
    check(alpha(live, scale: 1, 5.5, 0.5) > opaque, "live chip has pins")
    check(alpha(live, scale: 1, 12.5, 6.5) > opaque, "live chip has the tall waveform bar")
    check(alpha(live, scale: 1, 1.5, 8.5) > opaque, "chip frame sits on whole pixels")
    let stale = icon(.none, .stale, scale: 1)
    check(alpha(stale, scale: 1, 5.5, 0.5) < clear, "stale chip is unplugged (no pins)")
    check(alpha(stale, scale: 1, 3.5, 5.5) > opaque && alpha(stale, scale: 1, 4.5, 6.5) < clear,
          "a delayed chip shows hollow squares instead of bars")
    check(alpha(icon(.healthy, .stale, scale: 1), scale: 1, 13.5, 7.5) > opaque,
          "the badge leaves all three hollow squares intact")
    check(alpha(icon(.none, .offline, scale: 1), scale: 1, 3.5, 5.5) < clear, "an offline chip is empty")
    let auth = icon(.none, .authRequired)
    check(alpha(auth, scale: 2, 11.25, 4.25) > opaque && alpha(auth, scale: 2, 11, 6) < clear, "key bow ring")
    let authWithBadge = icon(.healthy, .authRequired)
    var erasedKeyPixels = 0
    for row in 0..<18 {
        for column in 0..<28 {
            let at = (row * 36 + column) * 4 + 3
            if auth[at] > opaque && authWithBadge[at] < 128 { erasedKeyPixels += 1 }
        }
    }
    check(erasedKeyPixels == 0, "the badge leaves the sign-in key whole (\(erasedKeyPixels) pixels erased)")
    check(alpha(auth, scale: 2, 5, 6) > opaque, "key shaft")

    let centre = (13.25, 13.25)
    let leftHalf = (11.25, 13.25)
    let rightHalf = (15.25, 13.25)
    let leftEdge = (9.75, 13.25)
    let rightEdge = (17.25, 13.25)
    func ink(_ attention: VisualAttention, _ freshness: Freshness, at point: (Double, Double)) -> Bool? {
        let value = alpha(icon(attention, freshness), scale: 2, point.0, point.1)
        return value > opaque ? true : (value < clear ? false : nil)
    }
    for point in [centre, leftHalf, rightHalf, leftEdge, rightEdge] {
        check(ink(.healthy, .live, at: point) == true, "live healthy badge is a full 9pt disc at \(point)")
    }
    check(ink(.progressing, .live, at: leftHalf) == true && ink(.progressing, .live, at: leftEdge) == true,
          "progressing badge: left half is solid")
    check(ink(.progressing, .live, at: rightHalf) == false && ink(.progressing, .live, at: rightEdge) == true,
          "progressing badge: right half is an open ring")
    for freshness in [Freshness.stale, .offline, .authRequired] {
        check(ink(.healthy, freshness, at: centre) == false && ink(.healthy, freshness, at: rightHalf) == false,
              "last-known healthy badge is an empty ring (\(freshness))")
        check(ink(.progressing, freshness, at: centre) == true && ink(.progressing, freshness, at: rightHalf) == false
            && ink(.progressing, freshness, at: leftHalf) == false,
            "last-known progressing badge is a ring with a centre dot (\(freshness))")
        for attention in [VisualAttention.healthy, .progressing, .completed, .actionRequired] {
            check(ink(attention, freshness, at: leftEdge) == true && ink(attention, freshness, at: rightEdge) == true,
                  "last-known \(attention) badge is outlined by a ring (\(freshness))")
        }
        check(ink(.actionRequired, freshness, at: centre) == true
            && ink(.actionRequired, freshness, at: (12.25, 12.25)) == true
            && ink(.actionRequired, freshness, at: (14.75, 12.25)) == true
            && ink(.actionRequired, freshness, at: (13.25, 11.25)) == false
            && ink(.actionRequired, freshness, at: (11.25, 13.25)) == false,
            "last-known failure badge is a cross in a ring (\(freshness))")
        check(ink(.degraded, freshness, at: (13.25, 14.25)) == false && ink(.degraded, freshness, at: (13.25, 16.25)) == true,
              "last-known degraded badge is a triangle outline (\(freshness))")
    }
    let staleHealthy1x = icon(.healthy, .stale, scale: 1)
    let staleDegraded1x = icon(.degraded, .stale, scale: 1)
    let staleAction1x = icon(.actionRequired, .stale, scale: 1)
    check(staleHealthy1x != staleDegraded1x && staleDegraded1x != staleAction1x && staleHealthy1x != staleAction1x,
          "1x hollow badges for healthy, degraded, and action_required differ")
    check(alpha(staleAction1x, scale: 1, 13.5, 13.5) > opaque
        && alpha(staleHealthy1x, scale: 1, 13.5, 13.5) < clear,
        "1x last-known action_required badge keeps the cross in its ring")
    check(ink(.degraded, .live, at: (13.25, 14.25)) == true, "live degraded badge is a solid triangle")
    check(ink(.actionRequired, .live, at: centre) == true && ink(.actionRequired, .live, at: rightEdge) == false,
          "live failure badge is a bare cross")
    check(ink(.completed, .live, at: (12.75, 15.25)) == true && ink(.completed, .live, at: rightEdge) == false,
          "live completed badge is a bare check mark")
    check(ink(.healthy, .live, at: (8.75, 15.25)) == false, "badge knocks a 1pt ring out of the chip frame")
    check(ink(.none, .live, at: (8.75, 15.25)) == true, "frame is intact without a badge")
    check(ink(.none, .offline, at: (8.25, 8.75)) == true && ink(.none, .stale, at: (8.25, 8.75)) == false,
          "an offline chip is struck through, a delayed one is not")
    check(ink(.actionRequired, .offline, at: (8.25, 8.75)) == true, "the slash stays clear of the badge")

    let states = VisualAttention.allCases.flatMap { attention in
        Freshness.allCases.map { (attention: attention, freshness: $0) }
    }
    for scale in [1, 2] {
        for (pet, pose) in [(false, PetPose.rest), (true, .rest), (true, .hoverPerk)] {
            var seen = Set<[UInt8]>()
            for state in states {
                let pixels = icon(state.attention, state.freshness, pet: pet, pose: pose, scale: scale)
                check(seen.insert(pixels).inserted, "duplicate \(pet ? "Batch" : "chip") \(state) \(pose) at \(scale)x")
            }
        }
    }

    let perk = icon(.healthy, .live, pet: true, pose: .hoverPerk)
    check(alpha(perk, scale: 2, 6.25, 7.25) > opaque, "hover perk eyes carry a sparkle")
    check(alpha(perk, scale: 2, 4.25, 8.25) < clear, "hover perk eyes are cut out")
    check(alpha(icon(.healthy, .live, pet: true), scale: 2, 6.25, 7.25) < clear, "resting eyes have no sparkle")
    check(alpha(icon(.none, .live, pet: true, pose: .sleepingZ), scale: 2, 9, 0.75) > opaque, "sleeping pet floats a z")
    check(alpha(icon(.none, .live, pet: true), scale: 2, 9, 0.75) < clear, "resting pet has no z")
    for state in states {
        let face = icon(state.attention, state.freshness, pet: true)
        if state.attention != .none, state.freshness == .live || state.freshness == .stale {
            let bare = icon(.none, state.freshness, pet: true)
            let differs = [1, 2].allSatisfy { scale in
                let badge = icon(state.attention, state.freshness, pet: true, scale: scale)
                let plain = icon(.none, state.freshness, pet: true, scale: scale)
                let corner = [(13.5, 12.5), (15.5, 12.5), (14.5, 14.5), (12.5, 15.5), (16.5, 15.5), (14.5, 17.5)]
                return corner.contains { abs(Int(alpha(badge, scale: scale, $0.0, $0.1)) - Int(alpha(plain, scale: scale, $0.0, $0.1))) > 120 }
            }
            check(differs && face != bare, "Batch wears a legible status badge: \(state)")
        }
        check(alpha(face, scale: 2, 0, 0) < clear, "transparent corner: \(state)")
    }
    let failedHop = icon(.actionRequired, .live, pet: true, pose: .celebrateHop)
    check(alpha(failedHop, scale: 2, 14.25, 14.25) > opaque && alpha(failedHop, scale: 2, 14.25, 12.25) < clear,
          "a tap keeps the failure badge: it cannot create a success ticket")
    let closed = icon(.healthy, .live, pet: true, blink: .closedNew)
    for frame in [PetBlinkFrame.squashOld, .squashNew] {
        let squint = icon(.healthy, .live, pet: true, blink: frame)
        check(squint != closed && squint != icon(.healthy, .live, pet: true), "distinct partial blink")
    }
    let poses = PetPose.allCases.map { icon(.healthy, .live, pet: true, pose: $0) }
    for i in poses.indices {
        for j in poses.indices where j > i {
            check(poses[i] != poses[j], "poses \(PetPose.allCases[i]) and \(PetPose.allCases[j]) differ")
        }
    }
    check(PetPose.allCases.count == 13, "expected 13 expressive pet poses")
    check(alpha(icon(.progressing, .live, pet: true, pose: .loadingA), scale: 2, 9.0, 1.5) > opaque,
          "loading pose carries overhead barbell")
    check(alpha(icon(.healthy, .live, pet: true, pose: .sprintingA), scale: 2, 1.25, 3.0) > opaque,
          "sprinting pose carries speed ticks")
    check(alpha(icon(.degraded, .live, pet: true, pose: .sweating), scale: 2, 16.0, 2.5) > opaque,
          "sweating pose carries brow droplet")
    check(alpha(icon(.degraded, .live, pet: true, pose: .dozing), scale: 2, 15.0, 0.75) > opaque,
          "dozing pose carries side z")

    // Verify all 8 reactive PetState derivations and strict priority order match snapshot.rs.
    let petNow: UInt64 = 1_765_100_000
    func petSnap(worst: String, jobsJSON: String) throws -> BarSnapshot {
        let json = """
        {"schema_version":1,"generated_at_unix":\(petNow),"poll_interval_seconds":30,"worst_attention":"\(worst)","fleet_freshness":"live","counts":{"action_required":0,"degraded":0,"progressing":0,"healthy":0,"completed_unseen":0,"auth_required_clusters":0},"sessions":[],"jobs":[\(jobsJSON)],"transitions":[]}
        """
        return try JSONDecoder().decode(BarSnapshot.self, from: Data(json.utf8))
    }
    func jobJSON(_ id: String, state: String = "RUNNING", terminal: Bool = false, attention: String = "healthy", extra: String = "") -> String {
        let tail = extra.isEmpty ? "" : ",\(extra)"
        return """
        {"job_id":"\(id)","display_name":"job-\(id)","project_alias":"p","project_root":"/work/p","scheduler_state":"\(state)","terminal":\(terminal),"attention":"\(attention)","freshness":"live","headline":"ok","observed_at_unix":\(petNow),"observed_nodes":1,"expected_nodes":1,"supports_allocation_conclusions":true\(tail)}
        """
    }
    check(derivePetState(snapshot: try petSnap(worst: "none", jobsJSON: ""), nowUnix: petNow) == .sleeping, "idle -> sleeping")
    let doneJob = jobJSON("100", state: "COMPLETED", terminal: true, attention: "completed")
    check(derivePetState(snapshot: try petSnap(worst: "completed", jobsJSON: doneJob), nowUnix: petNow) == .celebrating, "completed -> celebrating")
    let workingJob = jobJSON("101", extra: "\"gpu_util_pct\":45.0")
    check(derivePetState(snapshot: try petSnap(worst: "healthy", jobsJSON: workingJob), nowUnix: petNow) == .working, "moderate GPU -> working")
    let sprintJob = jobJSON("102", extra: "\"telemetry\":{\"gpu_util_pct\":92.0,\"gpu_sampled_at_unix\":\(petNow)}")
    check(derivePetState(snapshot: try petSnap(worst: "healthy", jobsJSON: "\(workingJob),\(sprintJob)"), nowUnix: petNow) == .sprinting, "high GPU -> sprinting")
    let loadingJob = jobJSON("103", attention: "progressing", extra: "\"active_phase\":\"model_load\"")
    check(derivePetState(snapshot: try petSnap(worst: "progressing", jobsJSON: "\(sprintJob),\(loadingJob)"), nowUnix: petNow) == .loading, "loading beats sprinting")
    let sweatingJob = jobJSON("104", extra: "\"telemetry\":{\"gpu_util_pct\":88.0,\"power_w\":650.0,\"power_limit_w\":700.0,\"gpu_sampled_at_unix\":\(petNow)}")
    check(derivePetState(snapshot: try petSnap(worst: "healthy", jobsJSON: "\(loadingJob),\(sweatingJob)"), nowUnix: petNow) == .sweating, "sweating beats loading")
    let dozingJob = jobJSON("105", attention: "degraded", extra: "\"reason_kinds\":[\"undeclared_idle\"]")
    check(derivePetState(snapshot: try petSnap(worst: "degraded", jobsJSON: "\(sweatingJob),\(dozingJob)"), nowUnix: petNow) == .dozing, "dozing beats sweating")
    let alertCovJob = jobJSON("106", extra: "\"telemetry\":{\"telemetry_uptime_pct\":32.0}")
    check(derivePetState(snapshot: try petSnap(worst: "degraded", jobsJSON: "\(dozingJob),\(alertCovJob)"), nowUnix: petNow) == .alert, "alert coverage beats dozing")

    // Good news is what changed since the last poll, never a first look.
    let waitingJob = jobJSON("107", extra: "\"services\":[{\"name\":\"api\",\"status\":\"starting\",\"ready\":false}]")
    let readyJob = jobJSON("107", extra: "\"services\":[{\"name\":\"api\",\"status\":\"ready\",\"ready\":true}]")
    let waiting = try petSnap(worst: "progressing", jobsJSON: waitingJob)
    let ready = try petSnap(worst: "healthy", jobsJSON: readyJob)
    check(GoodNews(from: waiting, to: ready).readyServices == ["\(ready.jobs[0].id)|api"], "a service that became ready is news")
    check(GoodNews(from: nil, to: ready).readyServices.isEmpty && GoodNews(from: ready, to: ready).readyServices.isEmpty, "ready before the last poll is no news")
    let wasRunning = try petSnap(worst: "healthy", jobsJSON: jobJSON("100"))
    check(GoodNews(from: wasRunning, to: try petSnap(worst: "completed", jobsJSON: doneJob)).jobCompleted, "a completed job is news")
    let stillFailing = try petSnap(worst: "action_required", jobsJSON: "\(doneJob),\(jobJSON("108", state: "FAILED", terminal: true, attention: "action_required"))")
    check(!GoodNews(from: wasRunning, to: stillFailing).jobCompleted, "no celebration while a job needs action")
    let failedNow = try petSnap(worst: "completed", jobsJSON: jobJSON("100", state: "CANCELLED", terminal: true, attention: "none"))
    check(!GoodNews(from: wasRunning, to: failedNow).jobCompleted, "a cancelled job is not celebrated")

    return rendered
}
