import os
import json
from datetime import datetime, timezone
 
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
ANALYSIS_DIR = os.path.join(SCRIPT_DIR, "analysis_output")
DASHBOARD_FILE = os.path.join(SCRIPT_DIR, "dashboard.html")
COUNTRY_CSV = os.path.join(SCRIPT_DIR, "country.csv")
 
def parse_txt_file(filename):
    """Generic parser for the output txt files."""
    filepath = os.path.join(ANALYSIS_DIR, filename)
    if not os.path.exists(filepath):
        print(f"Warning: {filepath} not found.")
        return []
   
    data = []
    with open(filepath, "r", encoding="utf-8") as f:
        lines = f.readlines()
       
    in_data = False
    for line in lines:
        line = line.strip()
        if not line:
            continue
        if line.startswith("Total rows:"):
            break
        if in_data:
            parts = line.split()
            if parts:
                data.append(parts)
        if line.startswith("-") and len(line) > 10:
            in_data = True
    return data
 
def load_data():
    """Loads and parses all required data files."""
    data = {
        "users": parse_txt_file("by_user_distinct_users.txt"),
        "purchased": parse_txt_file("by_item_total_purchased.txt"),
        "abandoned": parse_txt_file("by_item_cart_not_purchased.txt"),
        "no_purchase": parse_txt_file("by_session_no_purchase.txt"),
        "country_purch": parse_txt_file("by_country_total_purchased.txt"),
        "country_no_purch": parse_txt_file("by_country_sessions_no_purchase.txt"),
        "funnel_stages": parse_txt_file("by_funnel_stages.txt"),
        "top_sessions": parse_txt_file("top_sessions.txt"),
        "peak_activity": parse_txt_file("peak_activity.txt")
    }
   
    # Load Country Mapping
    country_names = {}
    if os.path.exists(COUNTRY_CSV):
        with open(COUNTRY_CSV, "r", encoding="utf-8") as f:
            for line in f:
                parts = line.strip().split(',')
                if len(parts) >= 2:
                    cid, cname = parts[0], parts[1]
                    if cid not in country_names:
                        country_names[cid] = cname
    data["country_names"] = country_names
    return data
 
def prepare_metrics(data):
    """Prepares structured data for JSON embedding."""
    # Convert arrays to dictionaries where appropriate, or leave as arrays.
    # The frontend JavaScript will handle the dynamic filtering and aggregation.
    return data
 
def build_html(js_data_json):
    """Builds the final HTML string with integrated CSS and JS."""
    now_utc = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')
   
    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>E-Commerce Observability</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;600;700&display=swap" rel="stylesheet">
    <style>
        :root {{
            --bg-color: #0f172a;
            --text-color: #f8fafc;
            --glass-bg: rgba(30, 41, 59, 0.7);
            --glass-border: rgba(255, 255, 255, 0.1);
            --accent-primary: #3b82f6;
            --accent-success: #10b981;
            --accent-warning: #f59e0b;
            --accent-danger: #ef4444;
            --text-muted: #94a3b8;
        }}
       
        * {{ box-sizing: border-box; margin: 0; padding: 0; font-family: 'Inter', sans-serif; }}
        body {{ background-color: var(--bg-color); color: var(--text-color); min-height: 100vh; }}
       
        /* Loading Shimmer */
        .loading-shimmer {{
            background: #1e293b;
            background-image: linear-gradient(to right, #1e293b 0%, #334155 20%, #1e293b 40%, #1e293b 100%);
            background-repeat: no-repeat;
            background-size: 800px 100%;
            animation-duration: 1.5s;
            animation-fill-mode: forwards;
            animation-iteration-count: infinite;
            animation-name: placeholderShimmer;
            animation-timing-function: linear;
            border-radius: 8px;
        }}
        @keyframes placeholderShimmer {{ 0% {{ background-position: -468px 0; }} 100% {{ background-position: 468px 0; }} }}
        .is-loading > * {{ visibility: hidden; }}
       
        /* Sticky Header */
        header {{
            position: sticky; top: 0; z-index: 100;
            background: rgba(15, 23, 42, 0.9);
            backdrop-filter: blur(12px);
            border-bottom: 1px solid var(--glass-border);
            padding: 1rem 2rem;
            display: flex; justify-content: space-between; align-items: center;
            flex-wrap: wrap; gap: 1rem;
        }}
       
        .header-title h1 {{ font-size: 1.5rem; font-weight: 700; letter-spacing: -0.5px; }}
        .header-meta {{ font-size: 0.8rem; color: var(--text-muted); margin-top: 0.2rem; }}
       
        .filter-controls {{ display: flex; gap: 1rem; align-items: center; }}
        select {{
            background: var(--glass-bg); color: var(--text-color);
            border: 1px solid var(--glass-border); padding: 0.5rem 1rem;
            border-radius: 8px; outline: none; font-size: 0.9rem;
            cursor: pointer; transition: all 0.2s;
        }}
        select:hover {{ border-color: var(--accent-primary); box-shadow: 0 0 10px rgba(59, 130, 246, 0.2); }}
       
        /* Main Layout */
        main {{ padding: 2rem; max-width: 1600px; margin: 0 auto; display: flex; flex-direction: column; gap: 2rem; }}
       
        /* System Health */
        .system-health {{
            display: flex; gap: 2rem; padding: 1rem 1.5rem;
            background: var(--glass-bg); border: 1px solid var(--glass-border);
            border-radius: 12px; font-size: 0.9rem; align-items: center;
        }}
        .health-item {{ display: flex; align-items: center; gap: 0.5rem; }}
        .status-dot {{ width: 10px; height: 10px; border-radius: 50%; }}
        .status-stable {{ background: var(--accent-success); box-shadow: 0 0 8px var(--accent-success); }}
        .status-moderate {{ background: var(--accent-warning); box-shadow: 0 0 8px var(--accent-warning); }}
        .status-critical {{ background: var(--accent-danger); box-shadow: 0 0 8px var(--accent-danger); }}
       
        /* Grid Layouts */
        .kpi-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 1.5rem; }}
        .hero-section {{ display: flex; flex-direction: column; gap: 1.5rem; }}
        .row-2col {{ display: grid; grid-template-columns: 2fr 1fr; gap: 1.5rem; }}
        .row-3col {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(350px, 1fr)); gap: 1.5rem; }}
       
        @media (max-width: 1024px) {{
            .row-2col {{ grid-template-columns: 1fr; }}
            main {{ padding: 1rem; }}
        }}
       
        /* Cards */
        .card {{
            background: var(--glass-bg); border: 1px solid var(--glass-border);
            border-radius: 16px; padding: 1.5rem; backdrop-filter: blur(10px);
            display: flex; flex-direction: column; transition: transform 0.2s, box-shadow 0.2s;
        }}
        .card:hover {{ box-shadow: 0 8px 30px rgba(0,0,0,0.2); transform: translateY(-2px); }}
       
        .kpi-title {{ font-size: 0.85rem; color: var(--text-muted); text-transform: uppercase; letter-spacing: 1px; }}
        .kpi-value {{ font-size: 2rem; font-weight: 700; margin-top: 0.5rem; color: #fff; }}
        .kpi-sub {{ font-size: 0.8rem; color: var(--accent-primary); margin-top: 0.2rem; }}
       
        .card-header {{ font-size: 1.1rem; font-weight: 600; margin-bottom: 1rem; border-bottom: 1px solid var(--glass-border); padding-bottom: 0.5rem; }}
       
        /* Charts */
        .chart-container {{ position: relative; height: 300px; width: 100%; }}
        .chart-container.hero {{ height: 400px; }}
       
        /* Session Table */
        .table-container {{ overflow-x: auto; max-height: 400px; overflow-y: auto; }}
        table {{ width: 100%; border-collapse: collapse; text-align: left; font-size: 0.9rem; }}
        th {{ position: sticky; top: 0; background: #1e293b; color: var(--text-muted); padding: 0.75rem 1rem; font-weight: 600; }}
        td {{ padding: 0.75rem 1rem; border-bottom: 1px solid var(--glass-border); }}
        tbody tr:hover {{ background: rgba(255,255,255,0.05); }}
       
        .badge {{ padding: 0.25rem 0.6rem; border-radius: 12px; font-size: 0.75rem; font-weight: 600; text-transform: uppercase; letter-spacing: 0.5px; }}
        .badge-purchased {{ background: rgba(16, 185, 129, 0.2); color: var(--accent-success); border: 1px solid rgba(16, 185, 129, 0.3); }}
        .badge-abandoned {{ background: rgba(245, 158, 11, 0.2); color: var(--accent-warning); border: 1px solid rgba(245, 158, 11, 0.3); }}
        .badge-browsing {{ background: rgba(148, 163, 184, 0.2); color: var(--text-muted); border: 1px solid rgba(148, 163, 184, 0.3); }}
       
        .journey {{ display: flex; align-items: center; gap: 0.4rem; font-size: 0.8rem; flex-wrap: wrap; }}
        .journey-step {{ background: rgba(255,255,255,0.1); padding: 0.1rem 0.4rem; border-radius: 4px; }}
        .journey-arrow {{ color: var(--text-muted); }}
       
        /* Insights */
        .insights-list {{ display: flex; flex-direction: column; gap: 1rem; }}
        .insight-item {{ padding: 1rem; background: rgba(59, 130, 246, 0.1); border-left: 3px solid var(--accent-primary); border-radius: 0 8px 8px 0; font-size: 0.95rem; line-height: 1.5; }}
    </style>
</head>
<body class="is-loading">
    <header>
        <div class="header-title">
            <h1>E-Commerce Observability</h1>
            <div class="header-meta">Last Updated: {now_utc} | Dataset Window: Last <span id="window-span">7</span> Days</div>
        </div>
        <div class="filter-controls">
            <label for="dateFilter">Timeframe:</label>
            <select id="dateFilter">
                <option value="All">All Time</option>
            </select>
        </div>
    </header>
 
    <main>
        <!-- System Health -->
        <div class="system-health" id="systemHealth">
            <!-- Populated by JS -->
        </div>
 
        <!-- Executive KPIs -->
        <div class="kpi-grid">
            <div class="card"><div class="kpi-title">Conv. Rate</div><div class="kpi-value" id="kpi-conv">0%</div><div class="kpi-sub" id="kpi-users">0 Distinct Users</div></div>
            <div class="card"><div class="kpi-title">Abandonment</div><div class="kpi-value" id="kpi-abandon">0%</div><div class="kpi-sub">Cart without purchase</div></div>
            <div class="card"><div class="kpi-title">Avg Session Depth</div><div class="kpi-value" id="kpi-depth">0</div><div class="kpi-sub">Events per session</div></div>
            <div class="card"><div class="kpi-title">Avg Duration</div><div class="kpi-value" id="kpi-duration">0s</div><div class="kpi-sub">Active session time</div></div>
        </div>
 
        <!-- Hero Trend + Insights -->
        <div class="row-2col">
            <div class="card">
                <div class="card-header">Traffic & Behavioral Trends</div>
                <div class="chart-container hero"><canvas id="heroChart"></canvas></div>
            </div>
            <div class="card">
                <div class="card-header">Operational Insights</div>
                <div class="insights-list" id="insightsPanel">
                    <!-- Populated by JS -->
                </div>
            </div>
        </div>
 
        <!-- Funnel + Countries -->
        <div class="row-2col">
            <div class="card">
                <div class="card-header">Conversion Funnel (Distinct Sessions)</div>
                <div class="chart-container"><canvas id="funnelChart"></canvas></div>
            </div>
            <div class="row-2col" style="grid-template-columns: 1fr;">
                <div class="card">
                    <div class="card-header">Purchases by Country</div>
                    <div class="chart-container" style="height: 120px;"><canvas id="countryPurchChart"></canvas></div>
                </div>
                <div class="card">
                    <div class="card-header">Abandonment by Country</div>
                    <div class="chart-container" style="height: 120px;"><canvas id="countryAbChart"></canvas></div>
                </div>
            </div>
        </div>
 
        <!-- Top Sessions -->
        <div class="card">
            <div class="card-header">Top Active Sessions</div>
            <div class="table-container">
                <table>
                    <thead>
                        <tr>
                            <th>Date</th>
                            <th>Session ID</th>
                            <th>Status</th>
                            <th>Duration</th>
                            <th>Depth</th>
                            <th>Country</th>
                            <th>Session Journey</th>
                        </tr>
                    </thead>
                    <tbody id="sessionTableBody">
                        <!-- Populated by JS -->
                    </tbody>
                </table>
            </div>
        </div>
    </main>
 
    <script>
        // Data Injected from Python
        const rawData = {js_data_json};
       
        let charts = {{}};
 
        // Remove loading state once JS starts
        document.body.classList.remove('is-loading');
 
        function formatDuration(seconds) {{
            seconds = parseInt(seconds) || 0;
            if (seconds < 60) return seconds + 's';
            const m = Math.floor(seconds / 60);
            const s = seconds % 60;
            if (m < 60) return `${{m}}m ${{s}}s`;
            const h = Math.floor(m / 60);
            const rm = m % 60;
            return `${{h}}h ${{rm.toString().padStart(2, '0')}}m`;
        }}
 
        function getCountryName(id) {{
            return rawData.country_names[id] || `ID: ${{id}}`;
        }}
 
        function initializeFilters() {{
            // Extract distinct dates from funnel data as baseline
            const dates = new Set();
            if(rawData.funnel_stages) {{
                rawData.funnel_stages.forEach(row => dates.add(row[0]));
            }}
            const sortedDates = Array.from(dates).sort((a,b) => a.localeCompare(b));
           
            const select = document.getElementById('dateFilter');
            sortedDates.forEach(date => {{
                const opt = document.createElement('option');
                opt.value = date;
                opt.textContent = date;
                select.appendChild(opt);
            }});
           
            document.getElementById('window-span').textContent = sortedDates.length;
           
            select.addEventListener('change', () => {{
                updateDashboard(select.value);
            }});
        }}
 
        function updateDashboard(selectedDate) {{
            // Filter logic
            const isAll = selectedDate === 'All';
            const filterByDate = (data) => data ? data.filter(r => isAll || r[0] === selectedDate) : [];
           
            const fUsers = filterByDate(rawData.users);
            const fPurch = filterByDate(rawData.purchased);
            const fAband = filterByDate(rawData.abandoned);
            const fNoPur = filterByDate(rawData.no_purchase);
            const fFunnel = filterByDate(rawData.funnel_stages);
            const fPeak = filterByDate(rawData.peak_activity);
            const fCountryP = filterByDate(rawData.country_purch);
            const fCountryA = filterByDate(rawData.country_no_purch);
            // Sessions don't need date filter if All, else filter
            const fSessions = filterByDate(rawData.top_sessions);
 
            // Compute KPIs
            let totalUsers = fUsers.reduce((sum, r) => sum + parseInt(r[1]), 0);
            let totalPurch = fPurch.reduce((sum, r) => sum + parseInt(r[1]), 0);
            let totalAband = fAband.reduce((sum, r) => sum + parseInt(r[1]), 0);
            let totalSessEvents = fSessions.reduce((sum, r) => sum + parseInt(r[2]), 0);
            let totalSessDur = fSessions.reduce((sum, r) => sum + parseInt(r[3]), 0);
            let sessionCount = fSessions.length;
 
            const convRate = totalUsers > 0 ? ((totalPurch / totalUsers) * 100).toFixed(1) : 0;
            // Abandonment rate: abandonment actions / (abandonment + purchases)
            const abandonRate = (totalAband + totalPurch) > 0 ? ((totalAband / (totalAband + totalPurch)) * 100).toFixed(1) : 0;
            const avgDepth = sessionCount > 0 ? (totalSessEvents / sessionCount).toFixed(1) : 0;
            const avgDur = sessionCount > 0 ? Math.floor(totalSessDur / sessionCount) : 0;
 
            document.getElementById('kpi-conv').textContent = `${{convRate}}%`;
            document.getElementById('kpi-users').textContent = `${{totalUsers.toLocaleString()}} Distinct Users`;
            document.getElementById('kpi-abandon').textContent = `${{abandonRate}}%`;
            document.getElementById('kpi-depth').textContent = avgDepth;
            document.getElementById('kpi-duration').textContent = formatDuration(avgDur);
 
            // Update System Health
            let healthHtml = '';
            if (convRate > 2.0 && abandonRate < 70) {{
                healthHtml += `<div class="health-item"><div class="status-dot status-stable"></div>Traffic Health: Stable</div>`;
                healthHtml += `<div class="health-item"><div class="status-dot status-stable"></div>Conversion: Healthy</div>`;
            }} else if (abandonRate > 80) {{
                healthHtml += `<div class="health-item"><div class="status-dot status-critical"></div>Traffic Health: At Risk</div>`;
                healthHtml += `<div class="health-item"><div class="status-dot status-critical"></div>Abandonment: Critical</div>`;
            }} else {{
                healthHtml += `<div class="health-item"><div class="status-dot status-moderate"></div>Traffic Health: Moderate</div>`;
                healthHtml += `<div class="health-item"><div class="status-dot status-moderate"></div>Conversion: Needs Attention</div>`;
            }}
            document.getElementById('systemHealth').innerHTML = healthHtml;
 
            // Update Insights
            let insightsHtml = '';
            // Spike detection
            if(fUsers.length > 1) {{
                const avg = totalUsers / fUsers.length;
                const maxDay = [...fUsers].sort((a,b) => parseInt(b[1]) - parseInt(a[1]))[0];
                if (parseInt(maxDay[1]) > avg * 1.3) {{
                    const pct = Math.round(((parseInt(maxDay[1]) - avg) / avg) * 100);
                    insightsHtml += `<div class="insight-item"><strong>Traffic Spike Detected:</strong> On ${{maxDay[0]}}, traffic surged +${{pct}}% above the period average.</div>`;
                }}
            }}
            // Peak Activity
            if (fPeak && fPeak.length > 0) {{
                const peakRow = [...fPeak].sort((a,b) => parseInt(b[2]) - parseInt(a[2]))[0];
                const h1 = parseInt(peakRow[1]);
                const h2 = (h1 + 1) % 24;
                insightsHtml += `<div class="insight-item"><strong>Peak Window:</strong> Highest volume observed on ${{peakRow[0]}} between ${{h1}}:00 and ${{h2}}:00.</div>`;
            }}
            // Funnel Insight
            if (fFunnel && fFunnel.length > 0) {{
                let sumLogin = 0, sumCart = 0;
                fFunnel.forEach(r => {{ sumLogin += parseInt(r[1]); sumCart += parseInt(r[3]); }});
                if (sumLogin > 0) {{
                    const cartRate = Math.round((sumCart / sumLogin) * 100);
                    insightsHtml += `<div class="insight-item"><strong>Cart Engagement:</strong> ${{cartRate}}% of login sessions progressed to adding items to the cart.</div>`;
                }}
            }}
            if (!insightsHtml) insightsHtml = '<div class="insight-item">Not enough data to generate insights for this timeframe.</div>';
            document.getElementById('insightsPanel').innerHTML = insightsHtml;
 
            // Session Table
            const tbody = document.getElementById('sessionTableBody');
            tbody.innerHTML = '';
            if (fSessions.length === 0) {{
                tbody.innerHTML = '<tr><td colspan="7" style="text-align:center; padding: 2rem;">No session data available for selected period.</td></tr>';
            }} else {{
                // show top 20 to avoid DOM lag
                fSessions.slice(0, 20).forEach(row => {{
                    const hasLogin = parseInt(row[5]) > 0;
                    const views = parseInt(row[6]) > 0;
                    const cart = parseInt(row[7]) > 0;
                    const purch = parseInt(row[8]) > 0;
                   
                    let badgeClass = 'badge-browsing';
                    let badgeText = 'Browsing';
                    if (purch) {{ badgeClass = 'badge-purchased'; badgeText = 'Purchased'; }}
                    else if (cart) {{ badgeClass = 'badge-abandoned'; badgeText = 'Abandoned'; }}
 
                    const tr = document.createElement('tr');
                   
                    let journeyHtml = '<div class="journey">';
                    const steps = [];
                    if(hasLogin) steps.push('Login');
                    if(views) steps.push('View');
                    if(cart) steps.push('Cart');
                    if(purch) steps.push('Purchase');
                    if(steps.length===0) steps.push('Unknown');
                   
                    steps.forEach((step, idx) => {{
                        journeyHtml += `<span class="journey-step">${{step}}</span>`;
                        if (idx < steps.length - 1) journeyHtml += '<span class="journey-arrow">→</span>';
                    }});
                    journeyHtml += '</div>';
 
                    tr.innerHTML = `
                        <td>${{row[0]}}</td>
                        <td style="font-family: monospace; font-size: 0.8rem; color: #94a3b8;">${{row[1].substring(0,12)}}...</td>
                        <td><span class="badge ${{badgeClass}}">${{badgeText}}</span></td>
                        <td>${{formatDuration(row[3])}}</td>
                        <td>${{row[2]}}</td>
                        <td>${{getCountryName(row[4])}}</td>
                        <td>${{journeyHtml}}</td>
                    `;
                    tbody.appendChild(tr);
                }});
            }}
 
            // Render Charts
            updateCharts(isAll, fUsers, fPurch, fAband, fFunnel, fCountryP, fCountryA);
        }}
 
        function createOrUpdateChart(id, type, dataConfig, optionsConfig) {{
            const ctx = document.getElementById(id).getContext('2d');
            if (charts[id]) {{
                charts[id].data = dataConfig;
                charts[id].options = optionsConfig;
                charts[id].update();
            }} else {{
                charts[id] = new Chart(ctx, {{ type: type, data: dataConfig, options: optionsConfig }});
            }}
        }}
 
        function updateCharts(isAll, fUsers, fPurch, fAband, fFunnel, fCountryP, fCountryA) {{
            // 1. Hero Chart (Line)
            const labels = fUsers.map(r => r[0]);
           
            // Gradient fill setup for hero
            const ctxHero = document.getElementById('heroChart').getContext('2d');
            const gradUsers = ctxHero.createLinearGradient(0,0,0,400);
            gradUsers.addColorStop(0, 'rgba(59, 130, 246, 0.5)');
            gradUsers.addColorStop(1, 'rgba(59, 130, 246, 0.0)');
           
            const heroData = {{
                labels: labels,
                datasets: [
                    {{
                        label: 'Distinct Users',
                        data: fUsers.map(r => parseInt(r[1])),
                        borderColor: '#3b82f6',
                        backgroundColor: gradUsers,
                        fill: true,
                        tension: 0.4
                    }},
                    {{
                        label: 'Purchases',
                        data: isAll ? fPurch.map(r => parseInt(r[1])) : fPurch.map(r => parseInt(r[1])),
                        borderColor: '#10b981',
                        backgroundColor: 'transparent',
                        borderDash: [5, 5],
                        tension: 0.4
                    }}
                ]
            }};
            const heroOptions = {{
                responsive: true, maintainAspectRatio: false,
                plugins: {{ legend: {{ labels: {{ color: '#fff' }} }} }},
                scales: {{
                    x: {{ ticks: {{ color: '#94a3b8' }}, grid: {{ color: 'rgba(255,255,255,0.05)' }} }},
                    y: {{ ticks: {{ color: '#94a3b8' }}, grid: {{ color: 'rgba(255,255,255,0.05)' }} }}
                }},
                interaction: {{ mode: 'index', intersect: false }}
            }};
            createOrUpdateChart('heroChart', 'line', heroData, heroOptions);
 
            // 2. Funnel Chart (Bar)
            let sLogin=0, sView=0, sCart=0, sPurch=0, sLogout=0;
            fFunnel.forEach(r => {{
                sLogin += parseInt(r[1]); sView += parseInt(r[2]);
                sCart += parseInt(r[3]); sPurch += parseInt(r[4]); sLogout += parseInt(r[5]);
            }});
            const funnelData = {{
                labels: ['Login', 'View Item', 'Add to Cart', 'Purchase', 'Logout'],
                datasets: [{{
                    label: 'Distinct Sessions',
                    data: [sLogin, sView, sCart, sPurch, sLogout],
                    backgroundColor: ['#3b82f6', '#60a5fa', '#f59e0b', '#10b981', '#94a3b8'],
                    borderRadius: 6
                }}]
            }};
            const funnelOptions = {{
                responsive: true, maintainAspectRatio: false,
                plugins: {{ legend: {{ display: false }} }},
                scales: {{
                    x: {{ ticks: {{ color: '#94a3b8' }}, grid: {{ display: false }} }},
                    y: {{ ticks: {{ color: '#94a3b8' }}, grid: {{ color: 'rgba(255,255,255,0.05)' }} }}
                }}
            }};
            createOrUpdateChart('funnelChart', 'bar', funnelData, funnelOptions);
 
            // 3. Country Purchasing (Horizontal Bar)
            const cPurchMap = {{}};
            fCountryP.forEach(r => {{ cPurchMap[r[1]] = (cPurchMap[r[1]] || 0) + parseInt(r[2]); }});
            const cpSorted = Object.entries(cPurchMap).sort((a,b) => b[1]-a[1]).slice(0,5);
           
            const cpData = {{
                labels: cpSorted.map(c => getCountryName(c[0])),
                datasets: [{{
                    label: 'Purchases',
                    data: cpSorted.map(c => c[1]),
                    backgroundColor: '#10b981',
                    borderRadius: 4
                }}]
            }};
            const cpOptions = {{
                indexAxis: 'y', responsive: true, maintainAspectRatio: false,
                plugins: {{ legend: {{ display: false }} }},
                scales: {{ x: {{ display: false }}, y: {{ ticks: {{ color: '#fff' }}, grid: {{ display: false }} }} }}
            }};
            createOrUpdateChart('countryPurchChart', 'bar', cpData, cpOptions);
 
            // 4. Country Abandonment (Horizontal Bar)
            const cAbMap = {{}};
            fCountryA.forEach(r => {{ cAbMap[r[1]] = (cAbMap[r[1]] || 0) + parseInt(r[2]); }});
            const caSorted = Object.entries(cAbMap).sort((a,b) => b[1]-a[1]).slice(0,5);
           
            const caData = {{
                labels: caSorted.map(c => getCountryName(c[0])),
                datasets: [{{
                    label: 'Abandoned Sessions',
                    data: caSorted.map(c => c[1]),
                    backgroundColor: '#f59e0b',
                    borderRadius: 4
                }}]
            }};
            const caOptions = {{
                indexAxis: 'y', responsive: true, maintainAspectRatio: false,
                plugins: {{ legend: {{ display: false }} }},
                scales: {{ x: {{ display: false }}, y: {{ ticks: {{ color: '#fff' }}, grid: {{ display: false }} }} }}
            }};
            createOrUpdateChart('countryAbChart', 'bar', caData, caOptions);
        }}
 
        // Init
        initializeFilters();
        updateDashboard('All');
 
    </script>
</body>
</html>
"""
    with open(DASHBOARD_FILE, "w", encoding="utf-8") as f:
        f.write(html)
    print(f"Interactive Observability Dashboard generated: {DASHBOARD_FILE}")
 
def main():
    print("Loading data from analysis output...")
    data = load_data()
    print("Preparing metrics...")
    metrics = prepare_metrics(data)
    print("Building HTML Dashboard...")
    build_html(json.dumps(metrics))
 
if __name__ == "__main__":
    main()