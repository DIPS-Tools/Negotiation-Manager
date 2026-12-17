from django.http import HttpResponse
from django.test import RequestFactory, SimpleTestCase, override_settings
from django.urls import clear_script_prefix, get_script_prefix

from custom_accounts.base_path import AppBasePathMiddleware


class NegotiationActionProxyTests(SimpleTestCase):
    def call_view(self, response=None, error=None):
        from unittest.mock import patch
        from custom_accounts.views import updatenegotiation
        request = RequestFactory().post(
            "/updatenegotiation", content_type="application/json",
            data={"action": "accept", "party": "consumer", "negotiationId": "abc"},
        )
        request.session = {"access_token": "test-token", "user_id": "consumer"}
        with patch("custom_accounts.views._current_user_role", return_value="consumer"), \
                patch("custom_accounts.views.requests.post", return_value=response, side_effect=error) as post:
            result = updatenegotiation.__wrapped__(request)
        self.assertEqual(post.call_args.kwargs["timeout"], 30)
        self.assertEqual(post.call_args.kwargs["headers"]["Authorization"], "Bearer test-token")
        return result

    def test_upstream_errors_preserve_status(self):
        import json
        import requests
        for status in (400, 403, 404, 409, 503):
            with self.subTest(status=status):
                response = requests.Response()
                response.status_code = status
                response._content = b'{"detail":"Action rejected"}'
                result = self.call_view(response=response)
                self.assertEqual(result.status_code, status)
                self.assertEqual(json.loads(result.content)["detail"], "Action rejected")

    def test_timeout_returns_bad_gateway(self):
        import requests
        result = self.call_view(error=requests.Timeout("private infrastructure details"))
        self.assertEqual(result.status_code, 502)
        self.assertNotIn(b"private infrastructure", result.content)

    def test_success_preserves_response(self):
        import json
        import requests
        response = requests.Response()
        response.status_code = 200
        response._content = b'{"negotiation_status":"accepted"}'
        result = self.call_view(response=response)
        self.assertEqual(result.status_code, 200)
        self.assertEqual(json.loads(result.content), {"negotiation_status": "accepted"})


class AppBasePathMiddlewareTests(SimpleTestCase):
    def setUp(self):
        self.factory = RequestFactory()

    def tearDown(self):
        clear_script_prefix()

    @override_settings(
        APP_BASE_PATH="/negotiation",
        APP_REQUEST_PREFIXES=("/negotiation",),
    )
    def test_default_path_is_stripped(self):
        request = self.factory.get("/negotiation/organization/home")

        middleware = AppBasePathMiddleware(lambda req: HttpResponse("ok"))
        middleware(request)

        self.assertEqual(request.path_info, "/organization/home")
        self.assertEqual(request.path, "/negotiation/organization/home")
        self.assertEqual(request.META["SCRIPT_NAME"], "/negotiation")
        self.assertEqual(get_script_prefix(), "/negotiation/")

    @override_settings(
        APP_BASE_PATH="/datapact/negotiation",
        APP_REQUEST_PREFIXES=("/datapact/negotiation", "/negotiation"),
    )
    def test_project_prefixed_browser_path_is_stripped(self):
        request = self.factory.get("/datapact/negotiation/organization/home")

        middleware = AppBasePathMiddleware(lambda req: HttpResponse("ok"))
        middleware(request)

        self.assertEqual(request.path_info, "/organization/home")
        self.assertEqual(request.path, "/datapact/negotiation/organization/home")
        self.assertEqual(request.META["SCRIPT_NAME"], "/datapact/negotiation")
        self.assertEqual(get_script_prefix(), "/datapact/negotiation/")

    @override_settings(
        APP_BASE_PATH="/datapact/negotiation",
        APP_REQUEST_PREFIXES=("/datapact/negotiation", "/negotiation"),
    )
    def test_rewritten_upstream_path_is_accepted(self):
        request = self.factory.get("/negotiation/organization/home")

        middleware = AppBasePathMiddleware(lambda req: HttpResponse("ok"))
        middleware(request)

        self.assertEqual(request.path_info, "/organization/home")
        self.assertEqual(request.path, "/datapact/negotiation/organization/home")
        self.assertEqual(request.META["SCRIPT_NAME"], "/datapact/negotiation")
        self.assertEqual(get_script_prefix(), "/datapact/negotiation/")

    @override_settings(
        APP_BASE_PATH="/upcast/negotiation",
        APP_REQUEST_PREFIXES=("/upcast/negotiation", "/negotiation"),
    )
    def test_root_path_keeps_external_prefix(self):
        request = self.factory.get("/negotiation")

        middleware = AppBasePathMiddleware(lambda req: HttpResponse("ok"))
        middleware(request)

        self.assertEqual(request.path_info, "/")
        self.assertEqual(request.path, "/upcast/negotiation/")
        self.assertEqual(request.META["PATH_INFO"], "/")
        self.assertEqual(request.META["SCRIPT_NAME"], "/upcast/negotiation")
        self.assertEqual(get_script_prefix(), "/upcast/negotiation/")
