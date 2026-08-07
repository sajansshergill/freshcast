from serving.dashboard import build_dashboard_context, render_dashboard_html


def test_dashboard_renders_without_local_data(tmp_path):
    context = build_dashboard_context(tmp_path)
    html = render_dashboard_html(context)

    assert context["forecast"]["rows"] == 0
    assert "FreshCast Operator Dashboard" in html
    assert "no feed data available" in html
