import base64
import json
import unittest
from urllib.parse import parse_qs

import jwt
import requests_mock

from alerta.app import create_app, db
from alerta.models.enums import Scope
from alerta.models.key import ApiKey
from alerta.models.token import Jwt


def fixture_id_token(claims):
    """Build an unsigned ID token for the mock provider's identity claims."""
    return jwt.encode(claims, key='', algorithm='none')


def basic_auth_header(config):
    credentials = f"{config['OAUTH2_CLIENT_ID']}:{config['OAUTH2_CLIENT_SECRET']}"
    return 'Basic ' + base64.b64encode(credentials.encode()).decode('ascii')


class AuthProvidersTestCase(unittest.TestCase):

    def setUp(self):
        pass

    def tearDown(self):
        db.destroy()

    @requests_mock.mock()
    def test_amazon_cognito(self, m):

        test_config = {
            'TESTING': True,
            'AUTH_REQUIRED': True,
            'AUTH_PROVIDER': 'cognito',
            'AWS_REGION': 'eu-west-1',
            'OAUTH2_CLIENT_ID': 'fixture-amazon-cognito-client-id',
            'OAUTH2_CLIENT_SECRET': 'fixture-client-secret',
            'COGNITO_USER_POOL_ID': 'eu-west-1_BMkhxuZsn',
            'COGNITO_DOMAIN': 'alerta-webui',
            'CUSTOMER_VIEWS': True,
        }

        authorization_grant = """
        {
          "code": "fixture-amazon-cognito-authorization-code",
          "clientId": "fixture-amazon-cognito-client-id",
          "redirectUri": "http://localhost:8000",
          "state": "mlmie0tj03i"
        }
        """

        discovery_doc = """
        {
          "authorization_endpoint": "https://alerta-webui.auth.eu-west-1.amazoncognito.com/oauth2/authorize",
          "id_token_signing_alg_values_supported": [
            "RS256"
          ],
          "issuer": "https://cognito-idp.eu-west-1.amazonaws.com/eu-west-1_BMkhxuZsn",
          "jwks_uri": "https://cognito-idp.eu-west-1.amazonaws.com/eu-west-1_BMkhxuZsn/.well-known/jwks.json",
          "response_types_supported": [
            "code",
            "token",
            "token id_token"
          ],
          "scopes_supported": [
            "openid",
            "email",
            "phone",
            "profile"
          ],
          "subject_types_supported": [
            "public"
          ],
          "token_endpoint": "https://alerta-webui.auth.eu-west-1.amazoncognito.com/oauth2/token",
          "token_endpoint_auth_methods_supported": [
            "client_secret_basic",
            "client_secret_post"
          ],
          "userinfo_endpoint": "https://alerta-webui.auth.eu-west-1.amazoncognito.com/oauth2/userInfo"
        }
        """

        access_token = {
            'id_token': fixture_id_token({
                'sub': '38faf1e8-6384-4598-81b5-84f43e91b3dc',
                'email_verified': True,
                'preferred_username': 'satterly',
                'picture': 'https://avataaars.io/',
                'name': 'Nick Satterly',
                'email': 'nfsatterly+2@gmail.com',
            }),
            'access_token': 'fixture-amazon-cognito-access-token',
            'refresh_token': 'fixture-amazon-cognito-refresh-token',
            'expires_in': 3600,
            'token_type': 'Bearer',
        }

        userinfo = r"""
        {
          "sub": "38faf1e8-6384-4598-81b5-84f43e91b3dc",
          "email_verified": "true",
          "name": "Nick Satterly",
          "preferred_username": "satterly",
          "given_name": "Nick",
          "family_name": "Satterly",
          "email": "nfsatterly+2@gmail.com",
          "picture": "https://avataaars.io/",
          "username": "satterly"
        }
        """

        m.get('https://cognito-idp.eu-west-1.amazonaws.com/eu-west-1_BMkhxuZsn/.well-known/openid-configuration', text=discovery_doc)
        m.post('https://alerta-webui.auth.eu-west-1.amazoncognito.com/oauth2/token', json=access_token)
        m.get('https://alerta-webui.auth.eu-west-1.amazoncognito.com/oauth2/userInfo', text=userinfo)

        self.app = create_app(test_config)
        self.client = self.app.test_client()

        with self.app.test_request_context('/'):
            self.app.preprocess_request()
            self.api_key = ApiKey(
                user='admin@alerta.io',
                scopes=[Scope.admin, Scope.read, Scope.write],
                text='demo-key'
            )
            self.api_key.create()

        self.headers = {
            'Authorization': f'Key {self.api_key.key}',
            'Content-type': 'application/json'
        }

        # add customer mapping
        payload = {
            'customer': 'Alphabet',
            'match': 'gmail.com'
        }
        response = self.client.post('/customer', data=json.dumps(payload),
                                    content_type='application/json', headers=self.headers)
        self.assertEqual(response.status_code, 201)

        response = self.client.post('/auth/openid', data=authorization_grant, content_type='application/json')
        self.assertEqual(response.status_code, 200, response.data)
        data = json.loads(response.data.decode('utf-8'))

        with self.app.test_request_context('/'):
            claims = Jwt.parse(data['token'], verify=False)

        self.assertEqual(claims.name, 'Nick Satterly', claims)
        self.assertEqual(claims.preferred_username, 'satterly', claims)
        self.assertEqual(claims.provider, 'cognito', claims)
        # self.assertEqual(claims.roles, ['user'], claims)
        self.assertEqual(claims.scopes, ['read', 'write'], claims)
        self.assertEqual(claims.email, 'nfsatterly+2@gmail.com', claims)
        self.assertEqual(claims.email_verified, True, claims)
        self.assertEqual(claims.customers, ['Alphabet'], claims)

        token_endpoint_request = m.request_history[2]
        self.assertEqual(
            token_endpoint_request.headers.get('Authorization'),
            basic_auth_header(test_config)
        )

    @requests_mock.mock()
    def test_azure_v1(self, m):

        test_config = {
            'TESTING': True,
            'AUTH_REQUIRED': True,
            'AUTH_PROVIDER': 'openid',
            'OIDC_ISSUER_URL': 'https://sts.windows.net/f24341ef-7a6f-4cff-abb7-99a11ab11127/',
            'OIDC_TOKEN_AUTH_METHODS': ['client_secret_post', 'client_secret_basic'],
            'OAUTH2_CLIENT_ID': 'fixture-azure-v1-client-id',
            'OAUTH2_CLIENT_SECRET': 'fixture-client-secret',
            'CUSTOMER_VIEWS': True,
        }

        authorization_grant = """
        {
          "code": "fixture-azure-v1-authorization-code",
          "clientId": "fixture-azure-v1-client-id",
          "redirectUri": "http://local.alerta.io:8000"
        }
        """

        discovery_doc = """
        {
          "authorization_endpoint": "https://login.microsoftonline.com/f24341ef-7a6f-4cff-abb7-99a11ab11127/oauth2/authorize",
          "token_endpoint": "https://login.microsoftonline.com/f24341ef-7a6f-4cff-abb7-99a11ab11127/oauth2/token",
          "token_endpoint_auth_methods_supported": [
            "client_secret_post",
            "private_key_jwt",
            "client_secret_basic"
          ],
          "jwks_uri": "https://login.microsoftonline.com/common/discovery/keys",
          "response_modes_supported": [
            "query",
            "fragment",
            "form_post"
          ],
          "subject_types_supported": [
            "pairwise"
          ],
          "id_token_signing_alg_values_supported": [
            "RS256"
          ],
          "http_logout_supported": true,
          "frontchannel_logout_supported": true,
          "end_session_endpoint": "https://login.microsoftonline.com/f24341ef-7a6f-4cff-abb7-99a11ab11127/oauth2/logout",
          "response_types_supported": [
            "code",
            "id_token",
            "code id_token",
            "token id_token",
            "token"
          ],
          "scopes_supported": [
            "openid"
          ],
          "issuer": "https://sts.windows.net/f24341ef-7a6f-4cff-abb7-99a11ab11127/",
          "claims_supported": [
            "sub",
            "iss",
            "cloud_instance_name",
            "cloud_instance_host_name",
            "cloud_graph_host_name",
            "msgraph_host",
            "aud",
            "exp",
            "iat",
            "auth_time",
            "acr",
            "amr",
            "nonce",
            "email",
            "given_name",
            "family_name",
            "nickname"
          ],
          "microsoft_multi_refresh_token": true,
          "check_session_iframe": "https://login.microsoftonline.com/f24341ef-7a6f-4cff-abb7-99a11ab11127/oauth2/checksession",
          "userinfo_endpoint": "https://login.microsoftonline.com/f24341ef-7a6f-4cff-abb7-99a11ab11127/openid/userinfo",
          "tenant_region_scope": "EU",
          "cloud_instance_name": "microsoftonline.com",
          "cloud_graph_host_name": "graph.windows.net",
          "msgraph_host": "graph.microsoft.com",
          "rbac_url": "https://pas.windows.net"
        }
        """

        jwks_uri = """
        {
          "keys": [
            {
              "kty": "RSA",
              "use": "sig",
              "kid": "N-lC0n-9DALqwhuHYnHQ63GeCXc",
              "x5t": "N-lC0n-9DALqwhuHYnHQ63GeCXc",
              "n": "t3J1hnS4aRZaZGq5JUw1iKsHynCUV9lMBe2MDArXGeQlN-w8Xw9vU6InqmPVvJsUVyUkKE0jzn4dYLcwbTuttQ0hmN-lzNfGol04KKMIVdtTs1P0wo_-VyJ88EuWM3lvDxyTw1PLim14UJ1856zdp2_kZLOSy-B46K96ENJ8b2yCP_VHRTd3GgNTrx-xeU66WJdlon6SSkxI85KIAzOR4vxrl2XZZx_DkVcsAHa8KXQRkbMw82F2SHAbgJTv8qjSHR_WXjoGs3Wgds9UUqgNDXSK6qTjoG53zj8-faRkK0Px4wRD9rVXt-pPcGaul3TEkUVhpe8SyrLWETFexJesSQ",
              "e": "AQAB",
              "x5c": [
                "MIIDBTCCAe2gAwIBAgIQP8sUV4hf2ZxPfw5DB0O9CjANBgkqhkiG9w0BAQsFADAtMSswKQYDVQQDEyJhY2NvdW50cy5hY2Nlc3Njb250cm9sLndpbmRvd3MubmV0MB4XDTE5MDIwMTAwMDAwMFoXDTIxMDIwMTAwMDAwMFowLTErMCkGA1UEAxMiYWNjb3VudHMuYWNjZXNzY29udHJvbC53aW5kb3dzLm5ldDCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBALdydYZ0uGkWWmRquSVMNYirB8pwlFfZTAXtjAwK1xnkJTfsPF8Pb1OiJ6pj1bybFFclJChNI85+HWC3MG07rbUNIZjfpczXxqJdOCijCFXbU7NT9MKP/lcifPBLljN5bw8ck8NTy4pteFCdfOes3adv5GSzksvgeOivehDSfG9sgj/1R0U3dxoDU68fsXlOuliXZaJ+kkpMSPOSiAMzkeL8a5dl2Wcfw5FXLAB2vCl0EZGzMPNhdkhwG4CU7/Ko0h0f1l46BrN1oHbPVFKoDQ10iuqk46Bud84/Pn2kZCtD8eMEQ/a1V7fqT3Bmrpd0xJFFYaXvEsqy1hExXsSXrEkCAwEAAaMhMB8wHQYDVR0OBBYEFH5JQzlFI3FE9VxkkUbFT9XQDxifMA0GCSqGSIb3DQEBCwUAA4IBAQCb7re2PWF5ictaUCi4Ki2AWE6fGbmVRUdf0GkI06KdHWSiOgkPdB7Oka1Fv/j4GCs/ezHa1+oAx8uU96GECBBEMnCYPqkjmNKdLYkIUrcwEe9qz12MOCKJkCuYsDdLUqv+e4wHssbAnJn2+L13UmfAb6FM1VTaKIQtPs4yZsdhnk4M+Ee2EpcvgwOl2na+m58ovspieEyI6II/TolzwP9NWbvHw5VlF0IYttQprjmQU3tQ2E6j3HpZ31B0nrnFWglUB7lEC+0mkyJUGzovNECsr+BIEMhTlCp2/rbruCCbZBppYAlbWlTFwXA8TqfE4DNATYgm90ObQANcTnHJeRV1"
              ]
            },
            {
              "kty": "RSA",
              "use": "sig",
              "kid": "HBxl9mAe6gxavCkcoOU2THsDNa0",
              "x5t": "HBxl9mAe6gxavCkcoOU2THsDNa0",
              "n": "0afCaiPd_xl_ewZGfOkxKwYPfI4Efu0COfzajK_gnviWk7w3R-88Dmb0j24DSn1qVR3ptCnA1-QUfUMyhvl8pT5-t7oRkLNPzp0hVV-dAG3ZoMaSEMW0wapshA6LVGROpBncDmc66hx5-t3eOFA24fiKfQiv2TJth3Y9jhHnLe7GBOoomWYx_pJiEG3mhYFIt7shaEwNcEjo34vr1WWzRm8D8gogjrJWd1moyeGftWLzvfp9e79QwHYJv907vQbFrT7LYuy8g7-Rpxujgumw2mx7CewcCZXwPiZ-raM3Ap1FhINiGpd5mbbYrFDDFIWAjWPUY6KNvXtc24yUfZr4MQ",
              "e": "AQAB",
              "x5c": [
                "MIIDBTCCAe2gAwIBAgIQWcq84CdVhKVEcKbZdMOMGjANBgkqhkiG9w0BAQsFADAtMSswKQYDVQQDEyJhY2NvdW50cy5hY2Nlc3Njb250cm9sLndpbmRvd3MubmV0MB4XDTE5MDMxNDAwMDAwMFoXDTIxMDMxNDAwMDAwMFowLTErMCkGA1UEAxMiYWNjb3VudHMuYWNjZXNzY29udHJvbC53aW5kb3dzLm5ldDCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBANGnwmoj3f8Zf3sGRnzpMSsGD3yOBH7tAjn82oyv4J74lpO8N0fvPA5m9I9uA0p9alUd6bQpwNfkFH1DMob5fKU+fre6EZCzT86dIVVfnQBt2aDGkhDFtMGqbIQOi1RkTqQZ3A5nOuocefrd3jhQNuH4in0Ir9kybYd2PY4R5y3uxgTqKJlmMf6SYhBt5oWBSLe7IWhMDXBI6N+L69Vls0ZvA/IKII6yVndZqMnhn7Vi8736fXu/UMB2Cb/dO70Gxa0+y2LsvIO/kacbo4LpsNpsewnsHAmV8D4mfq2jNwKdRYSDYhqXeZm22KxQwxSFgI1j1GOijb17XNuMlH2a+DECAwEAAaMhMB8wHQYDVR0OBBYEFIkZ5wrSV8lohIsreOmig7h5wQDkMA0GCSqGSIb3DQEBCwUAA4IBAQAd8sKZLwZBocM4pMIRKarK60907jQCOi1m449WyToUcYPXmU7wrjy9fkYwJdC5sniItVBJ3RIQbF/hyjwnRoIaEcWYMAftBnH+c19WIuiWjR3EHnIdxmSopezl/9FaTNghbKjZtrKK+jL/RdkMY9uWxwUFLjTAtMm24QOt2+CGntBA9ohQUgiML/mlUpf4qEqa2/Lh+bjiHl3smg4TwuIl0i/TMN9Rg7UgQ6BnqfgiuMl6BtBiatNollwgGNI2zJEi47MjdeMf8+C3tXs//asqqlqJCyVLwN7AN47ynYmkl89MleOfKIojhrGRxryZG2nRjD9u/kZbPJ8e3JE9px67"
              ]
            },
            {
              "kty": "RSA",
              "use": "sig",
              "kid": "M6pX7RHoraLsprfJeRCjSxuURhc",
              "x5t": "M6pX7RHoraLsprfJeRCjSxuURhc",
              "n": "xHScZMPo8FifoDcrgncWQ7mGJtiKhrsho0-uFPXg-OdnRKYudTD7-Bq1MDjcqWRf3IfDVjFJixQS61M7wm9wALDj--lLuJJ9jDUAWTA3xWvQLbiBM-gqU0sj4mc2lWm6nPfqlyYeWtQcSC0sYkLlayNgX4noKDaXivhVOp7bwGXq77MRzeL4-9qrRYKjuzHfZL7kNBCsqO185P0NI2Jtmw-EsqYsrCaHsfNRGRrTvUHUq3hWa859kK_5uNd7TeY2ZEwKVD8ezCmSfR59ZzyxTtuPpkCSHS9OtUvS3mqTYit73qcvprjl3R8hpjXLb8oftfpWr3hFRdpxrwuoQEO4QQ",
              "e": "AQAB",
              "x5c": [
                "MIIC8TCCAdmgAwIBAgIQfEWlTVc1uINEc9RBi6qHMjANBgkqhkiG9w0BAQsFADAjMSEwHwYDVQQDExhsb2dpbi5taWNyb3NvZnRvbmxpbmUudXMwHhcNMTgxMDE0MDAwMDAwWhcNMjAxMDE0MDAwMDAwWjAjMSEwHwYDVQQDExhsb2dpbi5taWNyb3NvZnRvbmxpbmUudXMwggEiMA0GCSqGSIb3DQEBAQUAA4IBDwAwggEKAoIBAQDEdJxkw+jwWJ+gNyuCdxZDuYYm2IqGuyGjT64U9eD452dEpi51MPv4GrUwONypZF/ch8NWMUmLFBLrUzvCb3AAsOP76Uu4kn2MNQBZMDfFa9AtuIEz6CpTSyPiZzaVabqc9+qXJh5a1BxILSxiQuVrI2BfiegoNpeK+FU6ntvAZervsxHN4vj72qtFgqO7Md9kvuQ0EKyo7Xzk/Q0jYm2bD4SypiysJoex81EZGtO9QdSreFZrzn2Qr/m413tN5jZkTApUPx7MKZJ9Hn1nPLFO24+mQJIdL061S9LeapNiK3vepy+muOXdHyGmNctvyh+1+laveEVF2nGvC6hAQ7hBAgMBAAGjITAfMB0GA1UdDgQWBBQ5TKadw06O0cvXrQbXW0Nb3M3h/DANBgkqhkiG9w0BAQsFAAOCAQEAI48JaFtwOFcYS/3pfS5+7cINrafXAKTL+/+he4q+RMx4TCu/L1dl9zS5W1BeJNO2GUznfI+b5KndrxdlB6qJIDf6TRHh6EqfA18oJP5NOiKhU4pgkF2UMUw4kjxaZ5fQrSoD9omjfHAFNjradnHA7GOAoF4iotvXDWDBWx9K4XNZHWvD11Td66zTg5IaEQDIZ+f8WS6nn/98nAVMDtR9zW7Te5h9kGJGfe6WiHVaGRPpBvqC4iypGHjbRwANwofZvmp5wP08hY1CsnKY5tfP+E2k/iAQgKKa6QoxXToYvP7rsSkglak8N5g/+FJGnq4wP6cOzgZpjdPMwaVt5432GA=="
              ]
            }
          ]
        }
        """

        access_token = {
            'token_type': 'Bearer',
            'scope': 'User.Read',
            'expires_in': '3600',
            'ext_expires_in': '3600',
            'expires_on': '1553983022',
            'not_before': '1553979122',
            'resource': '00000002-0000-0000-c000-000000000000',
            'access_token': 'fixture-azure-v1-access-token',
            'refresh_token': 'fixture-azure-v1-refresh-token',
            'id_token': fixture_id_token({
                'email': 'nfsatterly@gmail.com',
                'name': 'Nick Satterly',
                'sub': '9HYhdw_f767rXNIk52ja_6WMy17PCSLkmqvPHiprscc',
            }),
        }

        userinfo = r"""
        {
          "aio": "AVQAq/8KAAAAFfowTD/1PFNpiTdO2zhegMtdKv8enA2o5jRatUb6GvYsZg3DXiAwcLnGvLngrqtL1Kb4eInAWXgHIorirIGG2kycNq3C8fLk4jzrgoFl9yA=",
          "amr": "[\"pwd\"]",
          "email": "nfsatterly@gmail.com",
          "family_name": "Satterly",
          "given_name": "Nick",
          "idp": "live.com",
          "ipaddr": "145.14.112.103",
          "name": "Nick Satterly",
          "oid": "dca0acab-1727-412b-a03a-0e3a4b6626b1",
          "sub": "9HYhdw_f767rXNIk52ja_6WMy17PCSLkmqvPHiprscc",
          "tid": "f24341ef-7a6f-4cff-abb7-99a11ab11127",
          "unique_name": "live.com#nfsatterly@gmail.com",
          "uti": "EBafu2Mx2UekJd5Y_24fAA",
          "ver": "1.0"
        }
        """

        m.get('https://sts.windows.net/f24341ef-7a6f-4cff-abb7-99a11ab11127/.well-known/openid-configuration', text=discovery_doc)
        m.get('https://login.microsoftonline.com/common/discovery/keys', text=jwks_uri)
        m.post('https://login.microsoftonline.com/f24341ef-7a6f-4cff-abb7-99a11ab11127/oauth2/token', json=access_token)
        m.get('https://login.microsoftonline.com/f24341ef-7a6f-4cff-abb7-99a11ab11127/openid/userinfo', text=userinfo)

        self.app = create_app(test_config)
        self.client = self.app.test_client()

        with self.app.test_request_context('/'):
            self.app.preprocess_request()
            self.api_key = ApiKey(
                user='admin@alerta.io',
                scopes=[Scope.admin, Scope.read, Scope.write],
                text='demo-key'
            )
            self.api_key.create()

        self.headers = {
            'Authorization': f'Key {self.api_key.key}',
            'Content-type': 'application/json'
        }

        # add customer mapping
        payload = {
            'customer': 'Alerta IO',
            'match': 'nfsatterly@gmail.com'
        }
        response = self.client.post('/customer', data=json.dumps(payload),
                                    content_type='application/json', headers=self.headers)
        self.assertEqual(response.status_code, 201)

        response = self.client.post('/auth/openid', data=authorization_grant, content_type='application/json')
        self.assertEqual(response.status_code, 200, response.data)
        data = json.loads(response.data.decode('utf-8'))

        with self.app.test_request_context('/'):
            claims = Jwt.parse(data['token'], verify=False)

        self.assertEqual(claims.name, 'Nick Satterly', claims)
        self.assertEqual(claims.preferred_username, 'nfsatterly@gmail.com', claims)
        self.assertEqual(claims.email, 'nfsatterly@gmail.com', claims)
        self.assertEqual(claims.provider, 'openid', claims)
        # self.assertEqual(claims.roles, ['user'], claims)
        self.assertEqual(claims.scopes, ['read', 'write'], claims)
        self.assertEqual(claims.email_verified, True, claims)
        self.assertEqual(claims.customers, ['Alerta IO'], claims)

        token_endpoint_request = m.request_history[2]
        data = parse_qs(token_endpoint_request.text)
        self.assertEqual(data['client_id'], ['fixture-azure-v1-client-id'])
        self.assertEqual(data['client_secret'], ['fixture-client-secret'])

    @requests_mock.mock()
    def test_azure_v2(self, m):

        test_config = {
            'TESTING': True,
            'AUTH_REQUIRED': True,
            'AUTH_PROVIDER': 'azure',
            'AZURE_TENANT': 'common',
            'OIDC_TOKEN_AUTH_METHODS': ['client_secret_post', 'client_secret_basic'],
            'OAUTH2_CLIENT_ID': 'fixture-azure-v2-client-id',
            'OAUTH2_CLIENT_SECRET': 'fixture-client-secret',
            'CUSTOMER_VIEWS': True,
        }

        authorization_grant = """
        {
          "code": "fixture-azure-v2-authorization-code",
          "clientId": "fixture-azure-v2-client-id",
          "redirectUri": "http://localhost:8000",
          "state": "kr8y390mokk"
        }
        """

        discovery_doc = """
        {
          "authorization_endpoint": "https://login.microsoftonline.com/common/oauth2/v2.0/authorize",
          "token_endpoint": "https://login.microsoftonline.com/common/oauth2/v2.0/token",
          "token_endpoint_auth_methods_supported": [
            "client_secret_post",
            "private_key_jwt",
            "client_secret_basic"
          ],
          "jwks_uri": "https://login.microsoftonline.com/common/discovery/v2.0/keys",
          "response_modes_supported": [
            "query",
            "fragment",
            "form_post"
          ],
          "subject_types_supported": [
            "pairwise"
          ],
          "id_token_signing_alg_values_supported": [
            "RS256"
          ],
          "http_logout_supported": true,
          "frontchannel_logout_supported": true,
          "end_session_endpoint": "https://login.microsoftonline.com/common/oauth2/v2.0/logout",
          "response_types_supported": [
            "code",
            "id_token",
            "code id_token",
            "id_token token"
          ],
          "scopes_supported": [
            "openid",
            "profile",
            "email",
            "offline_access"
          ],
          "issuer": "https://login.microsoftonline.com/{tenantid}/v2.0",
          "claims_supported": [
            "sub",
            "iss",
            "cloud_instance_name",
            "cloud_instance_host_name",
            "cloud_graph_host_name",
            "msgraph_host",
            "aud",
            "exp",
            "iat",
            "auth_time",
            "acr",
            "nonce",
            "preferred_username",
            "name",
            "tid",
            "ver",
            "at_hash",
            "c_hash",
            "email"
          ],
          "request_uri_parameter_supported": false,
          "userinfo_endpoint": "https://graph.microsoft.com/oidc/userinfo",
          "tenant_region_scope": null,
          "cloud_instance_name": "microsoftonline.com",
          "cloud_graph_host_name": "graph.windows.net",
          "msgraph_host": "graph.microsoft.com",
          "rbac_url": "https://pas.windows.net"
        }
        """

        jwks_uri = """
        {
          "keys": [
            {
              "kty": "RSA",
              "use": "sig",
              "kid": "HBxl9mAe6gxavCkcoOU2THsDNa0",
              "x5t": "HBxl9mAe6gxavCkcoOU2THsDNa0",
              "n": "0afCaiPd_xl_ewZGfOkxKwYPfI4Efu0COfzajK_gnviWk7w3R-88Dmb0j24DSn1qVR3ptCnA1-QUfUMyhvl8pT5-t7oRkLNPzp0hVV-dAG3ZoMaSEMW0wapshA6LVGROpBncDmc66hx5-t3eOFA24fiKfQiv2TJth3Y9jhHnLe7GBOoomWYx_pJiEG3mhYFIt7shaEwNcEjo34vr1WWzRm8D8gogjrJWd1moyeGftWLzvfp9e79QwHYJv907vQbFrT7LYuy8g7-Rpxujgumw2mx7CewcCZXwPiZ-raM3Ap1FhINiGpd5mbbYrFDDFIWAjWPUY6KNvXtc24yUfZr4MQ",
              "e": "AQAB",
              "x5c": [
                "MIIDBTCCAe2gAwIBAgIQWcq84CdVhKVEcKbZdMOMGjANBgkqhkiG9w0BAQsFADAtMSswKQYDVQQDEyJhY2NvdW50cy5hY2Nlc3Njb250cm9sLndpbmRvd3MubmV0MB4XDTE5MDMxNDAwMDAwMFoXDTIxMDMxNDAwMDAwMFowLTErMCkGA1UEAxMiYWNjb3VudHMuYWNjZXNzY29udHJvbC53aW5kb3dzLm5ldDCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBANGnwmoj3f8Zf3sGRnzpMSsGD3yOBH7tAjn82oyv4J74lpO8N0fvPA5m9I9uA0p9alUd6bQpwNfkFH1DMob5fKU+fre6EZCzT86dIVVfnQBt2aDGkhDFtMGqbIQOi1RkTqQZ3A5nOuocefrd3jhQNuH4in0Ir9kybYd2PY4R5y3uxgTqKJlmMf6SYhBt5oWBSLe7IWhMDXBI6N+L69Vls0ZvA/IKII6yVndZqMnhn7Vi8736fXu/UMB2Cb/dO70Gxa0+y2LsvIO/kacbo4LpsNpsewnsHAmV8D4mfq2jNwKdRYSDYhqXeZm22KxQwxSFgI1j1GOijb17XNuMlH2a+DECAwEAAaMhMB8wHQYDVR0OBBYEFIkZ5wrSV8lohIsreOmig7h5wQDkMA0GCSqGSIb3DQEBCwUAA4IBAQAd8sKZLwZBocM4pMIRKarK60907jQCOi1m449WyToUcYPXmU7wrjy9fkYwJdC5sniItVBJ3RIQbF/hyjwnRoIaEcWYMAftBnH+c19WIuiWjR3EHnIdxmSopezl/9FaTNghbKjZtrKK+jL/RdkMY9uWxwUFLjTAtMm24QOt2+CGntBA9ohQUgiML/mlUpf4qEqa2/Lh+bjiHl3smg4TwuIl0i/TMN9Rg7UgQ6BnqfgiuMl6BtBiatNollwgGNI2zJEi47MjdeMf8+C3tXs//asqqlqJCyVLwN7AN47ynYmkl89MleOfKIojhrGRxryZG2nRjD9u/kZbPJ8e3JE9px67"
              ],
              "issuer": "https://login.microsoftonline.com/{tenantid}/v2.0"
            },
            {
              "kty": "RSA",
              "use": "sig",
              "kid": "CtfQC8Le-8NsC7oC2zQkZpcrfOc",
              "x5t": "CtfQC8Le-8NsC7oC2zQkZpcrfOc",
              "n": "jmRWLbot3VWk7VHgzdUS0Oac_FY4ffz-fXyqlFFByYxYcI2X1Bm51kBfw7YDvDxTEew5yGECElKCUaNoe4eWc0OCrLNTisjLJ3oS0XhR0DDKm8iB15ciyCpJxHoqhN9_fBjpaOBucKKNzKWU0dBu8biX_vS3h0hr2Bc6M5G9YVPIWBrOGPfwzUrk3d3gikyNF8lTvxWFzUj9yuUhuwlD2UuAEtwwKT0LC7aZz-GjuRwUxnuNNSlPie3imrlGeII1tnILNJ7bC3dJvoTr9M9lptAThDkFFahpssSsCir4dBkViDTMsDw5CC9jtPWKTwH33P6fSrcwxl0gZJKpFNlGyw",
              "e": "AQAB",
              "x5c": [
                "MIIDBTCCAe2gAwIBAgIQIKS1IbCfX7xH/fHDCq11ljANBgkqhkiG9w0BAQsFADAtMSswKQYDVQQDEyJhY2NvdW50cy5hY2Nlc3Njb250cm9sLndpbmRvd3MubmV0MB4XDTE5MDQyNDAwMDAwMFoXDTIxMDQyNDAwMDAwMFowLTErMCkGA1UEAxMiYWNjb3VudHMuYWNjZXNzY29udHJvbC53aW5kb3dzLm5ldDCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBAI5kVi26Ld1VpO1R4M3VEtDmnPxWOH38/n18qpRRQcmMWHCNl9QZudZAX8O2A7w8UxHsOchhAhJSglGjaHuHlnNDgqyzU4rIyyd6EtF4UdAwypvIgdeXIsgqScR6KoTff3wY6WjgbnCijcyllNHQbvG4l/70t4dIa9gXOjORvWFTyFgazhj38M1K5N3d4IpMjRfJU78Vhc1I/crlIbsJQ9lLgBLcMCk9Cwu2mc/ho7kcFMZ7jTUpT4nt4pq5RniCNbZyCzSe2wt3Sb6E6/TPZabQE4Q5BRWoabLErAoq+HQZFYg0zLA8OQgvY7T1ik8B99z+n0q3MMZdIGSSqRTZRssCAwEAAaMhMB8wHQYDVR0OBBYEFFjkfvrQ97CY5HSyrhd98vkwj0SuMA0GCSqGSIb3DQEBCwUAA4IBAQAHVEnT+HZIxZc2jIdPqKcwCyCR4t44dsDTLYpvLB87iAJHckWgSblqgi/2hgW773PURIFSVWZbyT+/EgDPy0Bd+SHn0P9f4dOSrEWK6Ug3/GsOnUzooJ4SNcP91Shv5y5n5kCcZuglpnTBil85q+ZgB44CXQ5dPzDlZgO2IcCi2ZCYPGZUvKWSFnkQa0pjXu6wAArj1wWGbX7LuaPsSkOD1MK0A1/ve9V9kTeYr0fmmP+hD2TtOY+5fcv9oMbMQuL99Pwr+erjN3dDz7bQ0SDK+E8cerYgorHqjSIxbgH55yR9M1ca8sRriTl8Ah0rLAp/JIpFzn35oyrzCf6zzzWh"
              ],
              "issuer": "https://login.microsoftonline.com/{tenantid}/v2.0"
            },
            {
              "kty": "RSA",
              "use": "sig",
              "kid": "u4OfNFPHwEBosHjtrauObV84LnY",
              "x5t": "u4OfNFPHwEBosHjtrauObV84LnY",
              "n": "oRRQG-ib30x09eWtDpL0wWahA-hgjc0lWoQU4lwBFjXV2PfPImiAvwxOxNG34Mgnw3K9huBYLsrvOQAbMdBmE8lwz8DFKMWqHqoH3xSqDGhIYFobQDiVRkkecpberH5hqJauSD7PiwDBSQ_RCDIjb0SOmSTpZR97Ws4k1z9158VRf4BUbGjzVt4tUAz_y2cI5JsXQfcgAPB3voP8eunxGwZ_iM8evw3hUOw7-nuiPyts7HSkvV6GMwrXfOymY_w07mYxw_2LnKInfsWBtcRIDG-Nrsj237LgtBhK7TkzuVrguq__-bkDwwF3qTRXGAX9KrwY4huRxDRslMIg30Hqgw",
              "e": "AQAB",
              "x5c": [
                "MIIDBTCCAe2gAwIBAgIQdEMOjSqDVbdN3mzb2IumCzANBgkqhkiG9w0BAQsFADAtMSswKQYDVQQDEyJhY2NvdW50cy5hY2Nlc3Njb250cm9sLndpbmRvd3MubmV0MB4XDTE5MDYwNDAwMDAwMFoXDTIxMDYwNDAwMDAwMFowLTErMCkGA1UEAxMiYWNjb3VudHMuYWNjZXNzY29udHJvbC53aW5kb3dzLm5ldDCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBAKEUUBvom99MdPXlrQ6S9MFmoQPoYI3NJVqEFOJcARY11dj3zyJogL8MTsTRt+DIJ8NyvYbgWC7K7zkAGzHQZhPJcM/AxSjFqh6qB98UqgxoSGBaG0A4lUZJHnKW3qx+YaiWrkg+z4sAwUkP0QgyI29Ejpkk6WUfe1rOJNc/defFUX+AVGxo81beLVAM/8tnCOSbF0H3IADwd76D/Hrp8RsGf4jPHr8N4VDsO/p7oj8rbOx0pL1ehjMK13zspmP8NO5mMcP9i5yiJ37FgbXESAxvja7I9t+y4LQYSu05M7la4Lqv//m5A8MBd6k0VxgF/Sq8GOIbkcQ0bJTCIN9B6oMCAwEAAaMhMB8wHQYDVR0OBBYEFNRP0Lf6MDeL11RDH0uL7H+/JqtLMA0GCSqGSIb3DQEBCwUAA4IBAQCJKR1nxp9Ij/yisCmDG7bdN1yHj/2HdVvyLfCCyReRfkB3cnTZVaIOBy5occGkdmsYJ+q8uqczkoCMAz3gvvq1c0msKEiNpqWNeU2aRXqyL3QZJ/GBmUK1I0tINPVv8j7znm0DcvHHXFvhzS8E4s8ai8vQkcpyac/7Z4PN43HtjDnkZo9Zxm7JahHshrhA8sSPvsuC4dQAcHbOrLbHG+HIo3Tq2pNl7mfQ9fVJ2FxbqlzPYr/rK8H2GTA6N55SuP3KTNvyL3RnMa3hXmGTdG1dpMFzD/IE623h/BqY6j29PyQC/+MUD4UCZ6KW9oIzpi27pKQagH1i1jpBU/ceH6AW"
              ],
              "issuer": "https://login.microsoftonline.com/{tenantid}/v2.0"
            },
            {
              "kty": "RSA",
              "use": "sig",
              "kid": "M6pX7RHoraLsprfJeRCjSxuURhc",
              "x5t": "M6pX7RHoraLsprfJeRCjSxuURhc",
              "n": "xHScZMPo8FifoDcrgncWQ7mGJtiKhrsho0-uFPXg-OdnRKYudTD7-Bq1MDjcqWRf3IfDVjFJixQS61M7wm9wALDj--lLuJJ9jDUAWTA3xWvQLbiBM-gqU0sj4mc2lWm6nPfqlyYeWtQcSC0sYkLlayNgX4noKDaXivhVOp7bwGXq77MRzeL4-9qrRYKjuzHfZL7kNBCsqO185P0NI2Jtmw-EsqYsrCaHsfNRGRrTvUHUq3hWa859kK_5uNd7TeY2ZEwKVD8ezCmSfR59ZzyxTtuPpkCSHS9OtUvS3mqTYit73qcvprjl3R8hpjXLb8oftfpWr3hFRdpxrwuoQEO4QQ",
              "e": "AQAB",
              "x5c": [
                "MIIC8TCCAdmgAwIBAgIQfEWlTVc1uINEc9RBi6qHMjANBgkqhkiG9w0BAQsFADAjMSEwHwYDVQQDExhsb2dpbi5taWNyb3NvZnRvbmxpbmUudXMwHhcNMTgxMDE0MDAwMDAwWhcNMjAxMDE0MDAwMDAwWjAjMSEwHwYDVQQDExhsb2dpbi5taWNyb3NvZnRvbmxpbmUudXMwggEiMA0GCSqGSIb3DQEBAQUAA4IBDwAwggEKAoIBAQDEdJxkw+jwWJ+gNyuCdxZDuYYm2IqGuyGjT64U9eD452dEpi51MPv4GrUwONypZF/ch8NWMUmLFBLrUzvCb3AAsOP76Uu4kn2MNQBZMDfFa9AtuIEz6CpTSyPiZzaVabqc9+qXJh5a1BxILSxiQuVrI2BfiegoNpeK+FU6ntvAZervsxHN4vj72qtFgqO7Md9kvuQ0EKyo7Xzk/Q0jYm2bD4SypiysJoex81EZGtO9QdSreFZrzn2Qr/m413tN5jZkTApUPx7MKZJ9Hn1nPLFO24+mQJIdL061S9LeapNiK3vepy+muOXdHyGmNctvyh+1+laveEVF2nGvC6hAQ7hBAgMBAAGjITAfMB0GA1UdDgQWBBQ5TKadw06O0cvXrQbXW0Nb3M3h/DANBgkqhkiG9w0BAQsFAAOCAQEAI48JaFtwOFcYS/3pfS5+7cINrafXAKTL+/+he4q+RMx4TCu/L1dl9zS5W1BeJNO2GUznfI+b5KndrxdlB6qJIDf6TRHh6EqfA18oJP5NOiKhU4pgkF2UMUw4kjxaZ5fQrSoD9omjfHAFNjradnHA7GOAoF4iotvXDWDBWx9K4XNZHWvD11Td66zTg5IaEQDIZ+f8WS6nn/98nAVMDtR9zW7Te5h9kGJGfe6WiHVaGRPpBvqC4iypGHjbRwANwofZvmp5wP08hY1CsnKY5tfP+E2k/iAQgKKa6QoxXToYvP7rsSkglak8N5g/+FJGnq4wP6cOzgZpjdPMwaVt5432GA=="
              ],
              "issuer": "https://login.microsoftonline.com/{tenantid}/v2.0"
            },
            {
              "kty": "RSA",
              "use": "sig",
              "kid": "1LTMzakihiRla_8z2BEJVXeWMqo",
              "x5t": "1LTMzakihiRla_8z2BEJVXeWMqo",
              "n": "3sKcJSD4cHwTY5jYm5lNEzqk3wON1CaARO5EoWIQt5u-X-ZnW61CiRZpWpfhKwRYU153td5R8p-AJDWT-NcEJ0MHU3KiuIEPmbgJpS7qkyURuHRucDM2lO4L4XfIlvizQrlyJnJcd09uLErZEO9PcvKiDHoois2B4fGj7CsAe5UZgExJvACDlsQSku2JUyDmZUZP2_u_gCuqNJM5o0hW7FKRI3MFoYCsqSEmHnnumuJ2jF0RHDRWQpodhlAR6uKLoiWHqHO3aG7scxYMj5cMzkpe1Kq_Dm5yyHkMCSJ_JaRhwymFfV_SWkqd3n-WVZT0ADLEq0RNi9tqZ43noUnO_w",
              "e": "AQAB",
              "x5c": [
                "MIIDYDCCAkigAwIBAgIJAIB4jVVJ3BeuMA0GCSqGSIb3DQEBCwUAMCkxJzAlBgNVBAMTHkxpdmUgSUQgU1RTIFNpZ25pbmcgUHVibGljIEtleTAeFw0xNjA0MDUxNDQzMzVaFw0yMTA0MDQxNDQzMzVaMCkxJzAlBgNVBAMTHkxpdmUgSUQgU1RTIFNpZ25pbmcgUHVibGljIEtleTCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBAN7CnCUg+HB8E2OY2JuZTRM6pN8DjdQmgETuRKFiELebvl/mZ1utQokWaVqX4SsEWFNed7XeUfKfgCQ1k/jXBCdDB1NyoriBD5m4CaUu6pMlEbh0bnAzNpTuC+F3yJb4s0K5ciZyXHdPbixK2RDvT3Lyogx6KIrNgeHxo+wrAHuVGYBMSbwAg5bEEpLtiVMg5mVGT9v7v4ArqjSTOaNIVuxSkSNzBaGArKkhJh557pridoxdERw0VkKaHYZQEerii6Ilh6hzt2hu7HMWDI+XDM5KXtSqvw5ucsh5DAkifyWkYcMphX1f0lpKnd5/llWU9AAyxKtETYvbameN56FJzv8CAwEAAaOBijCBhzAdBgNVHQ4EFgQU9IdLLpbC2S8Wn1MCXsdtFac9SRYwWQYDVR0jBFIwUIAU9IdLLpbC2S8Wn1MCXsdtFac9SRahLaQrMCkxJzAlBgNVBAMTHkxpdmUgSUQgU1RTIFNpZ25pbmcgUHVibGljIEtleYIJAIB4jVVJ3BeuMAsGA1UdDwQEAwIBxjANBgkqhkiG9w0BAQsFAAOCAQEAXk0sQAib0PGqvwELTlflQEKS++vqpWYPW/2gCVCn5shbyP1J7z1nT8kE/ZDVdl3LvGgTMfdDHaRF5ie5NjkTHmVOKbbHaWpTwUFbYAFBJGnx+s/9XSdmNmW9GlUjdpd6lCZxsI6888r0ptBgKINRRrkwMlq3jD1U0kv4JlsIhafUIOqGi4+hIDXBlY0F/HJPfUU75N885/r4CCxKhmfh3PBM35XOch/NGC67fLjqLN+TIWLoxnvil9m3jRjqOA9u50JUeDGZABIYIMcAdLpI2lcfru4wXcYXuQul22nAR7yOyGKNOKULoOTE4t4AeGRqCogXSxZgaTgKSBhvhE+MGg=="
              ],
              "issuer": "https://login.microsoftonline.com/9188040d-6c67-4c5b-b112-36a304b66dad/v2.0"
            },
            {
              "kty": "RSA",
              "use": "sig",
              "kid": "xP_zn6I1YkXcUUmlBoPuXTGsaxk",
              "x5t": "xP_zn6I1YkXcUUmlBoPuXTGsaxk",
              "n": "2pWatafeb3mB0A73-Z-URwrubwDldWvivRu19GNC61MBOb3fZ4I4lyhUhNuS7aJRPJIFB6zl-HFx1nHpGg74BHe0z9skODHYZEACd2iKBIet55DdduIe1CXsZ9keyEmNaGv3XS4OW_7IDM0j5wR9OHugUifkH3PQIcFvTYanHmXojTmgjIOWoz7y0okpyN9-FbZRzdfx-ej-njaj5gR8r69muwO5wlTbIG20V40R6zYh-QODMUpayy7jDGFGw5vjFH9Ca0tLZcNQq__JKE_mp-0fODOAQobOrBUoASFkyCd95BVW7KJrndvW7ofRWaCTuZZOy5SnU4asbjMrgxFZFw",
              "e": "AQAB",
              "x5c": [
                "MIIDYDCCAkigAwIBAgIJAJzCyTLC+DjJMA0GCSqGSIb3DQEBCwUAMCkxJzAlBgNVBAMTHkxpdmUgSUQgU1RTIFNpZ25pbmcgUHVibGljIEtleTAeFw0xNjA3MTMyMDMyMTFaFw0yMTA3MTIyMDMyMTFaMCkxJzAlBgNVBAMTHkxpdmUgSUQgU1RTIFNpZ25pbmcgUHVibGljIEtleTCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEBANqVmrWn3m95gdAO9/mflEcK7m8A5XVr4r0btfRjQutTATm932eCOJcoVITbku2iUTySBQes5fhxcdZx6RoO+AR3tM/bJDgx2GRAAndoigSHreeQ3XbiHtQl7GfZHshJjWhr910uDlv+yAzNI+cEfTh7oFIn5B9z0CHBb02Gpx5l6I05oIyDlqM+8tKJKcjffhW2Uc3X8fno/p42o+YEfK+vZrsDucJU2yBttFeNEes2IfkDgzFKWssu4wxhRsOb4xR/QmtLS2XDUKv/yShP5qftHzgzgEKGzqwVKAEhZMgnfeQVVuyia53b1u6H0Vmgk7mWTsuUp1OGrG4zK4MRWRcCAwEAAaOBijCBhzAdBgNVHQ4EFgQU11z579/IePwuc4WBdN4L0ljG4CUwWQYDVR0jBFIwUIAU11z579/IePwuc4WBdN4L0ljG4CWhLaQrMCkxJzAlBgNVBAMTHkxpdmUgSUQgU1RTIFNpZ25pbmcgUHVibGljIEtleYIJAJzCyTLC+DjJMAsGA1UdDwQEAwIBxjANBgkqhkiG9w0BAQsFAAOCAQEAiASLEpQseGNahE+9f9PQgmX3VgjJerNjXr1zXWXDJfFE31DxgsxddjcIgoBL9lwegOHHvwpzK1ecgH45xcJ0Z/40OgY8NITqXbQRfdgLrEGJCoyOQEbjb5PW5k2aOdn7LBxvDsH6Y8ax26v+EFMPh3G+xheh6bfoIRSK1b+44PfoDZoJ9NfJibOZ4Cq+wt/yOvpMYQDB/9CNo18wmA3RCLYjf2nAc7RO0PDYHSIq5QDWV+1awmXDKgIdRpYPpRtn9KFXQkpCeEc/lDTG+o6n7nC40wyjioyR6QmHGvNkMR4VfSoTKCTnFATyDpI1bqU2K7KNjUEsCYfwybFB8d6mjQ=="
              ],
              "issuer": "https://login.microsoftonline.com/9188040d-6c67-4c5b-b112-36a304b66dad/v2.0"
            }
          ]
        }
        """

        access_token = {
            'token_type': 'Bearer',
            'scope': 'openid profile email',
            'expires_in': 3600,
            'ext_expires_in': 3600,
            'access_token': 'fixture-azure-v2-access-token',
            'id_token': fixture_id_token({
                'sub': 'AAAAAAAAAAAAAAAAAAAAAFQtETVIxJHJ7HU4iNBUleM',
                'name': 'Nick Satterly',
                'preferred_username': 'nick.satterly@hotmail.com',
                'email': 'nick.satterly@hotmail.com',
            }),
        }

        userinfo = r"""
        {
          "sub": "AAAAAAAAAAAAAAAAAAAAAFQtETVIxJHJ7HU4iNBUleM"
        }
        """

        m.get('https://login.microsoftonline.com/common/v2.0/.well-known/openid-configuration', text=discovery_doc)
        m.get('https://login.microsoftonline.com/common/discovery/v2.0/keys', text=jwks_uri)
        m.post('https://login.microsoftonline.com/common/oauth2/v2.0/token', json=access_token)
        m.get('https://graph.microsoft.com/oidc/userinfo', text=userinfo)

        self.app = create_app(test_config)
        self.client = self.app.test_client()

        with self.app.test_request_context('/'):
            self.app.preprocess_request()
            self.api_key = ApiKey(
                user='admin@alerta.io',
                scopes=[Scope.admin, Scope.read, Scope.write],
                text='demo-key'
            )
            self.api_key.create()

        self.headers = {
            'Authorization': f'Key {self.api_key.key}',
            'Content-type': 'application/json'
        }

        # add customer mapping
        payload = {
            'customer': 'Hotmail',
            'match': 'hotmail.com'
        }
        response = self.client.post('/customer', data=json.dumps(payload),
                                    content_type='application/json', headers=self.headers)
        self.assertEqual(response.status_code, 201)

        response = self.client.post('/auth/openid', data=authorization_grant, content_type='application/json')
        self.assertEqual(response.status_code, 200, response.data)
        data = json.loads(response.data.decode('utf-8'))

        with self.app.test_request_context('/'):
            claims = Jwt.parse(data['token'], verify=False)

        self.assertEqual(claims.name, 'Nick Satterly', claims)
        self.assertEqual(claims.preferred_username, 'nick.satterly@hotmail.com', claims)
        self.assertEqual(claims.email, 'nick.satterly@hotmail.com', claims)
        self.assertEqual(claims.provider, 'azure', claims)
        # self.assertEqual(claims.roles, ['user'], claims)
        self.assertEqual(claims.scopes, ['read', 'write'], claims)
        self.assertEqual(claims.email_verified, True, claims)
        self.assertEqual(claims.customers, ['Hotmail'], claims)

        token_endpoint_request = m.request_history[2]
        data = parse_qs(token_endpoint_request.text)
        self.assertEqual(data['client_id'], ['fixture-azure-v2-client-id'])
        self.assertEqual(data['client_secret'], ['fixture-client-secret'])

    @requests_mock.mock()
    def test_github(self, m):

        test_config = {
            'TESTING': True,
            'AUTH_REQUIRED': True,
            'AUTH_PROVIDER': 'github',
            # 'GITHUB_URL': 'https://github.com',
            'OAUTH2_CLIENT_ID': 'fixture-github-client-id',
            'OAUTH2_CLIENT_SECRET': 'fixture-client-secret',
            # note that for testing ROLE and GROUP are reversed
            'GITHUB_ROLE_CLAIM': 'organizations',
            'GITHUB_GROUP_CLAIM': 'teams',
            'ALLOWED_GITHUB_ORGS': ['alerta'],
            'CUSTOMER_VIEWS': True,
        }

        authorization_grant = """
        {
          "code": "fixture-github-authorization-code",
          "clientId": "fixture-github-client-id",
          "redirectUri": "http://local.alerta.io:8000"
        }
        """

        access_token = {
            'access_token': 'fixture-github-access-token',
            'token_type': 'bearer',
            'scope': 'read:org,user:email',
        }

        profile = """
        {
          "login": "satterly",
          "id": 615058,
          "node_id": "MDQ6VXNlcgYxNTA1Nw==",
          "avatar_url": "https://avatars0.githubusercontent.com/u/615057?v=4",
          "gravatar_id": "",
          "url": "https://api.github.com/users/satterly",
          "html_url": "https://github.com/satterly",
          "followers_url": "https://api.github.com/users/satterly/followers",
          "following_url": "https://api.github.com/users/satterly/following{/other_user}",
          "gists_url": "https://api.github.com/users/satterly/gists{/gist_id}",
          "starred_url": "https://api.github.com/users/satterly/starred{/owner}{/repo}",
          "subscriptions_url": "https://api.github.com/users/satterly/subscriptions",
          "organizations_url": "https://api.github.com/users/satterly/orgs",
          "repos_url": "https://api.github.com/users/satterly/repos",
          "events_url": "https://api.github.com/users/satterly/events{/privacy}",
          "received_events_url": "https://api.github.com/users/satterly/received_events",
          "type": "User",
          "site_admin": false,
          "name": "Nick Satterly",
          "company": "@alerta",
          "blog": "",
          "location": "Stockholm",
          "email": null,
          "hireable": null,
          "bio": null,
          "public_repos": 29,
          "public_gists": 18,
          "followers": 76,
          "following": 4,
          "created_at": "2011-02-12T23:45:35Z",
          "updated_at": "2019-05-15T14:27:25Z"
        }
        """

        teams = """
        [
          {
            "id": 1,
            "node_id": "MDQ6VGVhbTE=",
            "url": "https://api.github.com/teams/1",
            "html_url": "https://github.com/orgs/github/teams/justice-league",
            "name": "Justice League",
            "slug": "justice-league",
            "description": "A great team.",
            "privacy": "closed",
            "permission": "admin",
            "members_url": "https://api.github.com/teams/1/members{/member}",
            "repositories_url": "https://api.github.com/teams/1/repos",
            "parent": null,
            "members_count": 3,
            "repos_count": 10,
            "created_at": "2017-07-14T16:53:42Z",
            "updated_at": "2017-08-17T12:37:15Z",
            "organization": {
              "login": "github",
              "id": 1,
              "node_id": "MDEyOk9yZ2FuaXphdGlvbjE=",
              "url": "https://api.github.com/orgs/github",
              "repos_url": "https://api.github.com/orgs/github/repos",
              "events_url": "https://api.github.com/orgs/github/events",
              "hooks_url": "https://api.github.com/orgs/github/hooks",
              "issues_url": "https://api.github.com/orgs/github/issues",
              "members_url": "https://api.github.com/orgs/github/members{/member}",
              "public_members_url": "https://api.github.com/orgs/github/public_members{/member}",
              "avatar_url": "https://github.com/images/error/octocat_happy.gif",
              "description": "A great organization",
              "name": "github",
              "company": "GitHub",
              "blog": "https://github.com/blog",
              "location": "San Francisco",
              "email": "octocat@github.com",
              "is_verified": true,
              "has_organization_projects": true,
              "has_repository_projects": true,
              "public_repos": 2,
              "public_gists": 1,
              "followers": 20,
              "following": 0,
              "html_url": "https://github.com/octocat",
              "created_at": "2008-01-14T04:33:35Z",
              "updated_at": "2017-08-17T12:37:15Z",
              "type": "Organization"
            }
          }
        ]
        """

        orgs = """
        [
          {
            "login": "ganglia",
            "id": 360097,
            "node_id": "MDEyOk9yZ2FuaXphdGlvbjM2MDA5Nw==",
            "url": "https://api.github.com/orgs/ganglia",
            "repos_url": "https://api.github.com/orgs/ganglia/repos",
            "events_url": "https://api.github.com/orgs/ganglia/events",
            "hooks_url": "https://api.github.com/orgs/ganglia/hooks",
            "issues_url": "https://api.github.com/orgs/ganglia/issues",
            "members_url": "https://api.github.com/orgs/ganglia/members{/member}",
            "public_members_url": "https://api.github.com/orgs/ganglia/public_members{/member}",
            "avatar_url": "https://avatars2.githubusercontent.com/u/360097?v=4",
            "description": null
          },
          {
            "login": "alerta",
            "id": 5067139,
            "node_id": "MDEyOk9yZ2FuaXphdGlvbjUwNjcxMzk=",
            "url": "https://api.github.com/orgs/alerta",
            "repos_url": "https://api.github.com/orgs/alerta/repos",
            "events_url": "https://api.github.com/orgs/alerta/events",
            "hooks_url": "https://api.github.com/orgs/alerta/hooks",
            "issues_url": "https://api.github.com/orgs/alerta/issues",
            "members_url": "https://api.github.com/orgs/alerta/members{/member}",
            "public_members_url": "https://api.github.com/orgs/alerta/public_members{/member}",
            "avatar_url": "https://avatars1.githubusercontent.com/u/5067139?v=4",
            "description": "@alertaio"
          }
        ]
        """

        m.post('https://github.com/login/oauth/access_token', json=access_token)
        m.get('https://api.github.com/user', text=profile)
        m.get('https://api.github.com/user/teams', text=teams)
        m.get('https://api.github.com/user/orgs', text=orgs)

        self.app = create_app(test_config)
        self.client = self.app.test_client()

        with self.app.test_request_context('/'):
            self.app.preprocess_request()
            self.api_key = ApiKey(
                user='admin@alerta.io',
                scopes=[Scope.admin, Scope.read, Scope.write],
                text='demo-key'
            )
            self.api_key.create()

        self.headers = {
            'Authorization': f'Key {self.api_key.key}',
            'Content-type': 'application/json'
        }

        # add customer mappings
        payload = {
            'customer': 'Alerta IO',
            'match': 'alerta'
        }
        response = self.client.post('/customer', data=json.dumps(payload),
                                    content_type='application/json', headers=self.headers)
        self.assertEqual(response.status_code, 201)
        payload = {
            'customer': 'Justice League',
            'match': 'github/justice-league'
        }
        response = self.client.post('/customer', data=json.dumps(payload),
                                    content_type='application/json', headers=self.headers)
        self.assertEqual(response.status_code, 201)

        response = self.client.post('/auth/github', data=authorization_grant, content_type='application/json')
        self.assertEqual(response.status_code, 200, response.data)
        data = json.loads(response.data.decode('utf-8'))

        with self.app.test_request_context('/'):
            claims = Jwt.parse(data['token'], verify=False)

        self.assertEqual(claims.name, 'Nick Satterly', claims)
        self.assertEqual(claims.preferred_username, '@satterly', claims)
        self.assertEqual(claims.provider, 'github', claims)
        self.assertEqual(claims.groups, ['github/justice-league'], claims)
        self.assertEqual(claims.orgs, ['ganglia', 'alerta'], claims)
        self.assertEqual(claims.scopes, ['read', 'write'], claims)
        self.assertEqual(claims.email_verified, False, claims)
        self.assertEqual(claims.customers, ['Justice League'], claims)

    @requests_mock.mock()
    def test_gitlab(self, m):

        test_config = {
            'TESTING': True,
            'AUTH_REQUIRED': True,
            'AUTH_PROVIDER': 'gitlab',
            # 'OIDC_ISSUER_URL': 'https://gitlab.com',
            'OAUTH2_CLIENT_ID': 'fixture-gitlab-client-id',
            'OAUTH2_CLIENT_SECRET': 'fixture-client-secret',
            # 'OIDC_CUSTOM_CLAIM': 'groups',
            'ALLOWED_GITLAB_GROUPS': ['alerta-project'],
            'CUSTOMER_VIEWS': True,
        }

        authorization_grant = """
        {
          "code": "fixture-gitlab-authorization-code",
          "clientId": "fixture-gitlab-client-id",
          "redirectUri": "http://local.alerta.io:8000"
        }
        """

        discovery_doc = """
        {
          "issuer": "https://gitlab.com",
          "authorization_endpoint": "https://gitlab.com/oauth/authorize",
          "token_endpoint": "https://gitlab.com/oauth/token",
          "userinfo_endpoint": "https://gitlab.com/oauth/userinfo",
          "jwks_uri": "https://gitlab.com/oauth/discovery/keys",
          "scopes_supported": [
            "api",
            "read_user",
            "sudo",
            "read_repository",
            "read_registry",
            "openid",
            "profile",
            "email"
          ],
          "response_types_supported": [
            "code",
            "token"
          ],
          "response_modes_supported": [
            "query",
            "fragment"
          ],
          "token_endpoint_auth_methods_supported": [
            "client_secret_basic",
            "client_secret_post"
          ],
          "subject_types_supported": [
            "public"
          ],
          "id_token_signing_alg_values_supported": [
            "RS256"
          ],
          "claim_types_supported": [
            "normal"
          ],
          "claims_supported": [
            "iss",
            "sub",
            "aud",
            "exp",
            "iat",
            "sub_legacy",
            "name",
            "nickname",
            "email",
            "email_verified",
            "website",
            "profile",
            "picture",
            "groups"
          ]
        }
        """

        jwks_uri = """
        {
          "keys": [
            {
              "kty": "RSA",
              "kid": "kewiQq9jiC84CvSsJYOB-N6A8WFLSV20Mb-y7IlWDSQ",
              "e": "AQAB",
              "n": "5RyvCSgBoOGNE03CMcJ9Bzo1JDvsU8XgddvRuJtdJAIq5zJ8fiUEGCnMfAZI4of36YXBuBalIycqkgxrRkSOENRUCWN45bf8xsQCcQ8zZxozu0St4w5S-aC7N7UTTarPZTp4BZH8ttUm-VnK4aEdMx9L3Izo0hxaJ135undTuA6gQpK-0nVsm6tRVq4akDe3OhC-7b2h6z7GWJX1SD4sAD3iaq4LZa8y1mvBBz6AIM9co8R-vU1_CduxKQc3KxCnqKALbEKXm0mTGsXha9aNv3pLNRNs_J-cCjBpb1EXAe_7qOURTiIHdv8_sdjcFTJ0OTeLWywuSf7mD0Wpx2LKcD6ImENbyq5IBuR1e2ghnh5Y9H33cuQ0FRni8ikq5W3xP3HSMfwlayhIAJN_WnmbhENRU-m2_hDPiD9JYF2CrQneLkE3kcazSdtarPbg9ZDiydHbKWCV-X7HxxIKEr9N7P1V5HKatF4ZUrG60e3eBnRyccPwmT66i9NYyrcy1_ZNN8D1DY8xh9kflUDy4dSYu4R7AEWxNJWQQov525v0MjD5FNAS03rpk4SuW3Mt7IP73m-_BpmIhW3LZsnmfd8xHRjf0M9veyJD0--ETGmh8t3_CXh3I3R9IbcSEntUl_2lCvc_6B-m8W-t2nZr4wvOq9-iaTQXAn1Au6EaOYWvDRE",
              "use": "sig",
              "alg": "RS256"
            }
          ]
        }
        """

        access_token = {
            'access_token': 'fixture-gitlab-access-token',
            'token_type': 'bearer',
            'refresh_token': 'fixture-gitlab-refresh-token',
            'scope': 'openid profile email',
            'created_at': 1553982929,
            'id_token': fixture_id_token({
                'sub': '1565012',
            }),
        }

        tokeninfo = """
        {
          "resource_owner_id": 1565012,
          "scopes": [
            "openid",
            "profile",
            "email"
          ],
          "expires_in_seconds": null,
          "application": {
            "uid": "fixture-gitlab-client-id"
          },
          "created_at": 1553982929
        }
        """

        userinfo = """
        {
          "sub": "1565012",
          "sub_legacy": "ed98b50db977e6ce17324aa922c3d0ebb037ba4c60d7def16b49c9dbbfb22c75",
          "name": "Nick Satterly",
          "nickname": "satterly",
          "email": "nfsatterly@gmail.com",
          "email_verified": true,
          "website": "http://alerta.io",
          "profile": "https://gitlab.com/satterly",
          "picture": "https://secure.gravatar.com/avatar/520444488b63424244e4c90a5b943b91?s=80&d=identicon",
          "groups": [
            "team-alerta",
            "alertaio",
            "alerta-project",
            "team-alerta/core",
            "team-alerta/cli",
            "team-alerta/sdk"
          ]
        }
        """

        m.get('https://gitlab.com/.well-known/openid-configuration', text=discovery_doc)
        m.get('https://gitlab.com/oauth/discovery/keys', text=jwks_uri)
        m.post('https://gitlab.com/oauth/token', json=access_token)
        m.get('https://gitlab.com/oauth/token/info', text=tokeninfo)
        m.get('https://gitlab.com/oauth/userinfo', text=userinfo)

        self.app = create_app(test_config)
        self.client = self.app.test_client()

        with self.app.test_request_context('/'):
            self.app.preprocess_request()
            self.api_key = ApiKey(
                user='admin@alerta.io',
                scopes=[Scope.admin, Scope.read, Scope.write],
                text='demo-key'
            )
            self.api_key.create()

        self.headers = {
            'Authorization': f'Key {self.api_key.key}',
            'Content-type': 'application/json'
        }

        # add customer mapping
        payload = {
            'customer': 'Alerta IO',
            'match': 'alertaio'
        }
        response = self.client.post('/customer', data=json.dumps(payload),
                                    content_type='application/json', headers=self.headers)
        self.assertEqual(response.status_code, 201)

        response = self.client.post('/auth/gitlab', data=authorization_grant, content_type='application/json')
        self.assertEqual(response.status_code, 200, response.data)
        data = json.loads(response.data.decode('utf-8'))

        with self.app.test_request_context('/'):
            claims = Jwt.parse(data['token'], verify=False)

        self.assertEqual(claims.name, 'Nick Satterly', claims)
        self.assertEqual(claims.preferred_username, 'satterly', claims)
        self.assertEqual(claims.email, 'nfsatterly@gmail.com', claims)
        self.assertEqual(claims.provider, 'gitlab', claims)
        self.assertEqual(claims.groups,
                         ['team-alerta', 'alertaio', 'alerta-project',
                             'team-alerta/core', 'team-alerta/cli', 'team-alerta/sdk'],
                         claims)
        self.assertEqual(claims.scopes, ['read', 'write'], claims)
        self.assertEqual(claims.email_verified, True, claims)
        self.assertEqual(claims.customers, ['Alerta IO'], claims)

        token_endpoint_request = m.request_history[2]
        self.assertEqual(
            token_endpoint_request.headers.get('Authorization'),
            basic_auth_header(test_config)
        )

    @requests_mock.mock()
    def test_google(self, m):

        test_config = {
            'TESTING': True,
            'AUTH_REQUIRED': True,
            'AUTH_PROVIDER': 'google',
            # 'OIDC_ISSUER_URL': 'https://accounts.google.com',
            'OIDC_TOKEN_AUTH_METHODS': ['client_secret_post', 'client_secret_basic'],
            'OAUTH2_CLIENT_ID': 'fixture-google-client-id',
            'OAUTH2_CLIENT_SECRET': 'fixture-client-secret',
            'CUSTOMER_VIEWS': True,
        }

        authorization_grant = """
        {
          "code": "fixture-google-authorization-code",
          "clientId": "fixture-google-client-id",
          "redirectUri": "http://local.alerta.io:8000"
        }
        """

        discovery_doc = """
        {
          "issuer": "https://accounts.google.com",
          "authorization_endpoint": "https://accounts.google.com/o/oauth2/v2/auth",
          "token_endpoint": "https://oauth2.googleapis.com/token",
          "userinfo_endpoint": "https://openidconnect.googleapis.com/v1/userinfo",
          "revocation_endpoint": "https://oauth2.googleapis.com/revoke",
          "jwks_uri": "https://www.googleapis.com/oauth2/v3/certs",
          "response_types_supported": [
            "code",
            "token",
            "id_token",
            "code token",
            "code id_token",
            "token id_token",
            "code token id_token",
            "none"
          ],
          "subject_types_supported": [
            "public"
          ],
          "id_token_signing_alg_values_supported": [
            "RS256"
          ],
          "scopes_supported": [
            "openid",
            "email",
            "profile"
          ],
          "token_endpoint_auth_methods_supported": [
            "client_secret_post",
            "client_secret_basic"
          ],
          "claims_supported": [
            "aud",
            "email",
            "email_verified",
            "exp",
            "family_name",
            "given_name",
            "iat",
            "iss",
            "locale",
            "name",
            "picture",
            "sub"
          ],
          "code_challenge_methods_supported": [
            "plain",
            "S256"
          ]
        }
        """

        jwks_uri = """
        {
          "keys": [
            {
              "alg": "RS256",
              "n": "yyeEmeK35F8P54ozfpsF79n59ZsOrcZdxQWsxrzm0qjdA5r_b-be-cQnWAw_2AoGdeWHX-Cz7uPFDMdEwzLGlpv3SELi34h8PkzjyO7xlbhsNs-ICnqUyUTA7CovKtpJ47PjiQnXcaRNCFUQbli8VlEqbVLuqFjC98igICpNYR-iiVIm0VCFtkq0p8vf1yQ493Pnx2Bm8fUx6SkeJ7wKPWQq_K4e6ZH40JWLk6c1U9W5qPKeckevdNLrdZY5lsTZ5zrRvuRBoIeZfp9bKSZGMtEja4xSCDKLrkcpb4qf6Ywx9rsZ4b8eHSLpVvUzNsj3GS7qK5flHzoccovhPVBbbQ",
              "use": "sig",
              "kid": "0905d6f9cd9b0f1f852e8b207e8f673abca4bf75",
              "e": "AQAB",
              "kty": "RSA"
            },
            {
              "kid": "a4313e7fd1e9e2a4ded3b292d2a7f4e519574308",
              "e": "AQAB",
              "kty": "RSA",
              "alg": "RS256",
              "n": "lO3_QoRd_D8UHAjFcdg0_8GOiLyWo4Viiy8cDLNGf8T1eQlqqhPYZmvGOPhyILWZ9FInOXT9AzH5KPfeOnMEzy4TqfGLtdcAlufqALe_qusmq7SSNIVfSw5iPZjzXk3BXjzoFNZLfqsoqheGzek-sJV1Ti5JQQ2hRPSZQhba9xVn6G8Uxr5ugVhHQ25P6HL4acjhuvpSPEFn7tivEIhWZEL35CeqHelf-48WA4PLzRVvfFMS-hW6erjX7uxT9mj8uT7zGl41_zBd9lMn2CQeP3aLDeQFoFaLaX2NZctRASErz6H9MIXQngM1piKnc84hmify-ZAsPpBcxw7heFpYRw",
              "use": "sig"
            }
          ]
        }
        """

        access_token = {
            'access_token': 'fixture-google-access-token',
            'expires_in': 3599,
            'scope': 'https://www.googleapis.com/auth/userinfo.profile https://www.googleapis.com/auth/userinfo.email openid',
            'token_type': 'Bearer',
            'id_token': fixture_id_token({
                'sub': '104004764824066359390',
                'email': 'nfsatterly@gmail.com',
                'email_verified': True,
                'name': 'Nick Satterly',
                'picture': 'https://lh6.googleusercontent.com/-JSgsn1ilXaE/AAAAAAAAAAI/AAAAAAAAALs/iDTrn1StZ5c/s96-c/photo.jpg',
            }),
        }

        userinfo = """
        {
          "sub": "104004764824066359390",
          "name": "Nick Satterly",
          "given_name": "Nick",
          "family_name": "Satterly",
          "picture": "https://lh6.googleusercontent.com/-JSgsn1ilXaE/AAAAAAAAAAI/AAAAAAAAALs/iDTrn1StZ5c/photo.jpg",
          "email": "nfsatterly@gmail.com",
          "email_verified": true,
          "locale": "en-GB"
        }
        """

        m.get('https://accounts.google.com/.well-known/openid-configuration', text=discovery_doc)
        m.get('https://www.googleapis.com/oauth2/v3/certs', text=jwks_uri)
        m.post('https://oauth2.googleapis.com/token', json=access_token)
        m.get('https://openidconnect.googleapis.com/v1/userinfo', text=userinfo)

        self.app = create_app(test_config)
        self.client = self.app.test_client()

        with self.app.test_request_context('/'):
            self.app.preprocess_request()
            self.api_key = ApiKey(
                user='admin@alerta.io',
                scopes=[Scope.admin, Scope.read, Scope.write],
                text='demo-key'
            )
            self.api_key.create()

        self.headers = {
            'Authorization': f'Key {self.api_key.key}',
            'Content-type': 'application/json'
        }

        # add customer mapping
        payload = {
            'customer': 'Google Inc.',
            'match': 'gmail.com'
        }
        response = self.client.post('/customer', data=json.dumps(payload),
                                    content_type='application/json', headers=self.headers)
        self.assertEqual(response.status_code, 201)

        response = self.client.post('/auth/google', data=authorization_grant, content_type='application/json')
        self.assertEqual(response.status_code, 200, response.data)
        data = json.loads(response.data.decode('utf-8'))

        with self.app.test_request_context('/'):
            claims = Jwt.parse(data['token'], verify=False)

        self.assertEqual(claims.name, 'Nick Satterly', claims)
        self.assertEqual(claims.preferred_username, 'nfsatterly@gmail.com', claims)
        self.assertEqual(claims.email, 'nfsatterly@gmail.com', claims)
        self.assertEqual(claims.provider, 'google', claims)
        # self.assertEqual(claims.roles, ['user'], claims)
        self.assertEqual(claims.scopes, ['read', 'write'], claims)
        self.assertEqual(claims.email_verified, True, claims)
        self.assertEqual(claims.customers, ['Google Inc.'], claims)

        token_endpoint_request = m.request_history[1]
        data = parse_qs(token_endpoint_request.text)
        self.assertEqual(data['client_id'], ['fixture-google-client-id'])
        self.assertEqual(data['client_secret'], ['fixture-client-secret'])

    @requests_mock.mock()
    def test_keycloak(self, m):

        test_config = {
            'TESTING': True,
            'AUTH_REQUIRED': True,
            'AUTH_PROVIDER': 'keycloak',
            'KEYCLOAK_URL': 'http://keycloak.local.alerta.io:9090/auth',
            'KEYCLOAK_REALM': 'master',
            'OAUTH2_CLIENT_ID': 'fixture-keycloak-client-id',
            'OAUTH2_CLIENT_SECRET': 'fixture-client-secret',
            'OIDC_CUSTOM_CLAIM': 'roles',
            # 'OIDC_ISSUER_URL': 'http://keycloak.local.alerta.io:9090/auth/realms/master',
            # 'OIDC_ROLE_CLAIM': 'roles',
            'ALLOWED_OIDC_ROLES': ['alerta-project'],
            'CUSTOMER_VIEWS': True
        }

        authorization_grant = """
        {
          "code": "fixture-keycloak-authorization-code",
          "clientId": "fixture-keycloak-client-id",
          "redirectUri": "http://local.alerta.io:8000",
          "state": "67xpd400cg7"
        }
        """

        discovery_doc = """
        {
          "issuer": "http://keycloak.local.alerta.io:9090/auth/realms/master",
          "authorization_endpoint": "http://keycloak.local.alerta.io:9090/auth/realms/master/protocol/openid-connect/auth",
          "token_endpoint": "http://keycloak.local.alerta.io:9090/auth/realms/master/protocol/openid-connect/token",
          "token_introspection_endpoint": "http://keycloak.local.alerta.io:9090/auth/realms/master/protocol/openid-connect/token/introspect",
          "userinfo_endpoint": "http://keycloak.local.alerta.io:9090/auth/realms/master/protocol/openid-connect/userinfo",
          "end_session_endpoint": "http://keycloak.local.alerta.io:9090/auth/realms/master/protocol/openid-connect/logout",
          "jwks_uri": "http://keycloak.local.alerta.io:9090/auth/realms/master/protocol/openid-connect/certs",
          "check_session_iframe": "http://keycloak.local.alerta.io:9090/auth/realms/master/protocol/openid-connect/login-status-iframe.html",
          "grant_types_supported": [
            "authorization_code",
            "implicit",
            "refresh_token",
            "password",
            "client_credentials"
          ],
          "response_types_supported": [
            "code",
            "none",
            "id_token",
            "token",
            "id_token token",
            "code id_token",
            "code token",
            "code id_token token"
          ],
          "subject_types_supported": [
            "public",
            "pairwise"
          ],
          "id_token_signing_alg_values_supported": [
            "ES384",
            "RS384",
            "HS256",
            "HS512",
            "ES256",
            "RS256",
            "HS384",
            "ES512",
            "RS512"
          ],
          "userinfo_signing_alg_values_supported": [
            "ES384",
            "RS384",
            "HS256",
            "HS512",
            "ES256",
            "RS256",
            "HS384",
            "ES512",
            "RS512",
            "none"
          ],
          "request_object_signing_alg_values_supported": [
            "ES384",
            "RS384",
            "ES256",
            "RS256",
            "ES512",
            "RS512",
            "none"
          ],
          "response_modes_supported": [
            "query",
            "fragment",
            "form_post"
          ],
          "registration_endpoint": "http://keycloak.local.alerta.io:9090/auth/realms/master/clients-registrations/openid-connect",
          "token_endpoint_auth_methods_supported": [
            "private_key_jwt",
            "client_secret_basic",
            "client_secret_post",
            "client_secret_jwt"
          ],
          "token_endpoint_auth_signing_alg_values_supported": [
            "RS256"
          ],
          "claims_supported": [
            "sub",
            "iss",
            "auth_time",
            "name",
            "given_name",
            "family_name",
            "preferred_username",
            "email"
          ],
          "claim_types_supported": [
            "normal"
          ],
          "claims_parameter_supported": false,
          "scopes_supported": [
            "openid",
            "address",
            "email",
            "offline_access",
            "phone",
            "profile",
            "roles",
            "web-origins"
          ],
          "request_parameter_supported": true,
          "request_uri_parameter_supported": true,
          "code_challenge_methods_supported": [
            "plain",
            "S256"
          ],
          "tls_client_certificate_bound_access_tokens": true,
          "introspection_endpoint": "http://keycloak.local.alerta.io:9090/auth/realms/master/protocol/openid-connect/token/introspect"
        }
        """

        jwks_uri = """
        {
          "keys": [
            {
              "kid": "ve675JT-ilurPYgTl3-CHmZap-Vt-ucMbEv3nvKc6Ic",
              "kty": "RSA",
              "alg": "RS256",
              "use": "sig",
              "n": "mKJV_q1RCxz0m8tB4gOmN640erE1a9jGsPY0n50l6_a_GCS5rgy6vawl9tKc5eBNh8Wc-pdzPjLFd-PqKUmKMOBGpm9riTrTVQoqvU6115qvi5XSAYX2mbaUFaz7GjrI1KU7W7SkWMRR7tAGNkYIOW2hSblhzJYst7w3uSs1cuTxzV11xkMx0Yh9uGNhkfIUR7FitlpAF5taeJuFV61YJo2sXb38TNun4dSeD9FD1U9odK4jguh37huBv1m8UE5sW2Ud90UuOz4gXUppxHpBIdssaGdTOOON40dT18naTRlQK1wzrO9czQKK47Zi9d1sNz4ciOwJFX1sEx2Nfj403w",
              "e": "AQAB"
            }
          ]
        }
        """

        access_token = {
            'access_token': 'fixture-keycloak-access-token',
            'expires_in': 60,
            'refresh_expires_in': 1800,
            'refresh_token': 'fixture-keycloak-refresh-token',
            'token_type': 'bearer',
            'id_token': fixture_id_token({
                'sub': '4eeaa122-08d8-47bc-b6d0-010481c055c5',
                'email_verified': True,
                'roles': ['create-realm', 'devops', 'admin'],
                'name': 'Nicholas Satterly',
                'preferred_username': 'nsatterl',
                'email': 'nick@alerta.dev',
            }),
            'not-before-policy': 0,
            'session_state': '66a1422a-cb28-472c-aa74-b8b13b508ddc',
            'scope': 'openid email profile',
        }

        userinfo = """
        {
          "sub": "4eeaa122-08d8-47bc-b6d0-010481c055c5",
          "email_verified": true,
          "roles": [
            "create-realm",
            "devops",
            "alerta-project",
            "admin"
          ],
          "name": "Nicholas Satterly",
          "preferred_username": "nsatterl",
          "given_name": "Nicholas",
          "family_name": "Satterly",
          "email": "nick@alerta.dev"
        }
        """

        m.get('http://keycloak.local.alerta.io:9090/auth/realms/master/.well-known/openid-configuration', text=discovery_doc)
        m.get('http://keycloak.local.alerta.io:9090/auth/realms/master/protocol/openid-connect/certs', text=jwks_uri)
        m.post('http://keycloak.local.alerta.io:9090/auth/realms/master/protocol/openid-connect/token', json=access_token)
        m.get('http://keycloak.local.alerta.io:9090/auth/realms/master/protocol/openid-connect/userinfo', text=userinfo)

        self.app = create_app(test_config)
        self.client = self.app.test_client()

        with self.app.test_request_context('/'):
            self.app.preprocess_request()
            self.api_key = ApiKey(
                user='admin@alerta.io',
                scopes=[Scope.admin, Scope.read, Scope.write],
                text='demo-key'
            )
            self.api_key.create()

        self.headers = {
            'Authorization': f'Key {self.api_key.key}',
            'Content-type': 'application/json'
        }

        # add customer mapping
        payload = {
            'customer': 'Domain Customer',
            'match': 'alerta.dev'
        }
        response = self.client.post('/customer', data=json.dumps(payload),
                                    content_type='application/json', headers=self.headers)
        self.assertEqual(response.status_code, 201)

        response = self.client.post('/auth/keycloak', data=authorization_grant, content_type='application/json')
        self.assertEqual(response.status_code, 200, response.data)
        data = json.loads(response.data.decode('utf-8'))

        with self.app.test_request_context('/'):
            claims = Jwt.parse(data['token'], verify=False)

        self.assertEqual(claims.name, 'Nicholas Satterly', claims)
        self.assertEqual(claims.preferred_username, 'nsatterl', claims)
        self.assertEqual(claims.email, 'nick@alerta.dev', claims)
        self.assertEqual(claims.provider, 'keycloak', claims)
        self.assertEqual(claims.roles, ['create-realm', 'devops', 'alerta-project', 'admin'], claims)
        self.assertEqual(claims.scopes, ['admin', 'read', 'write'], claims)
        self.assertEqual(claims.email_verified, True, claims)
        self.assertEqual(claims.customers, ['Domain Customer'], claims)

        token_endpoint_request = m.request_history[2]
        self.assertEqual(
            token_endpoint_request.headers.get('Authorization'),
            basic_auth_header(test_config)
        )

    @requests_mock.mock()
    def test_openid_auth0(self, m):

        test_config = {
            'TESTING': True,
            'AUTH_REQUIRED': True,
            'AUTH_PROVIDER': 'openid',
            'OIDC_ISSUER_URL': 'https://dev-66191jdr.eu.auth0.com/',
            'OAUTH2_CLIENT_ID': 'fixture-openid-auth0-client-id',
            'OAUTH2_CLIENT_SECRET': 'fixture-client-secret',
            'CUSTOMER_VIEWS': True
        }

        authorization_grant = """
        {
          "code": "fixture-openid-auth0-authorization-code",
          "clientId": "fixture-openid-auth0-client-id",
          "redirectUri": "http://local.alerta.io:8000",
          "state": "051pvr3x5e4y"
        }
        """

        discovery_doc = """
        {
          "issuer": "https://dev-66191jdr.eu.auth0.com/",
          "authorization_endpoint": "https://dev-66191jdr.eu.auth0.com/authorize",
          "token_endpoint": "https://dev-66191jdr.eu.auth0.com/oauth/token",
          "userinfo_endpoint": "https://dev-66191jdr.eu.auth0.com/userinfo",
          "mfa_challenge_endpoint": "https://dev-66191jdr.eu.auth0.com/mfa/challenge",
          "jwks_uri": "https://dev-66191jdr.eu.auth0.com/.well-known/jwks.json",
          "registration_endpoint": "https://dev-66191jdr.eu.auth0.com/oidc/register",
          "revocation_endpoint": "https://dev-66191jdr.eu.auth0.com/oauth/revoke",
          "scopes_supported": [
            "openid",
            "profile",
            "offline_access",
            "name",
            "given_name",
            "family_name",
            "nickname",
            "email",
            "email_verified",
            "picture",
            "created_at",
            "identities",
            "phone",
            "address"
          ],
          "response_types_supported": [
            "code",
            "token",
            "id_token",
            "code token",
            "code id_token",
            "token id_token",
            "code token id_token"
          ],
          "response_modes_supported": [
            "query",
            "fragment",
            "form_post"
          ],
          "subject_types_supported": [
            "public"
          ],
          "id_token_signing_alg_values_supported": [
            "HS256",
            "RS256"
          ],
          "token_endpoint_auth_methods_supported": [
            "client_secret_basic",
            "client_secret_post"
          ],
          "claims_supported": [
            "aud",
            "auth_time",
            "created_at",
            "email",
            "email_verified",
            "exp",
            "family_name",
            "given_name",
            "iat",
            "identities",
            "iss",
            "name",
            "nickname",
            "phone_number",
            "picture",
            "sub"
          ],
          "request_uri_parameter_supported": false
        }
        """

        jwks_uri = """
        {
          "keys": [
            {
              "alg": "RS256",
              "kty": "RSA",
              "use": "sig",
              "x5c": [
                "MIIDDTCCAfWgAwIBAgIJQGmNBJxybcLTMA0GCSqGSIb3DQEBCwUAMCQxIjAgBgNVBAMTGWRldi02NjE5MWpkci5ldS5hdXRoMC5jb20wHhcNMTkwMzMwMDYzODM1WhcNMzIxMjA2MDYzODM1WjAkMSIwIAYDVQQDExlkZXYtNjYxOTFqZHIuZXUuYXV0aDAuY29tMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAp2ZcAYOMRWIVqO8Ih3qiLXoL0antgVSsyJvlHmvWJN0Oyn9xkmXX3qbJRIYN13Dj2EW0A1mGZYZBHVPDCoAe7dWLFA8UyU8ofQofQ76AXn4zEhI5ETnj5ZkqSMTfZuA8sbKtLtO7alVTPok24a4sfm4ECG8k5Rx59UOX1JIVOsvQLnWhnxYmoe+fB52XqnhY6tXF3Y+v+QC2jCWo1yZpG/ZpegMu4WcmT3zqxWqT4pbamCUH49IfJbVhRISF9JQdytz/ylfzaow4+QTgpMQHx27L99AFhgL9moxglyMmI8OO8yyoabWdkE9GPtKYiaNwxlfagze6sA0XMuWAMAH3NwIDAQABo0IwQDAPBgNVHRMBAf8EBTADAQH/MB0GA1UdDgQWBBQ4VB9WhbNhas/0DpOGSvQqui8j6zAOBgNVHQ8BAf8EBAMCAoQwDQYJKoZIhvcNAQELBQADggEBACix5lFpyx46oTNwwsJKVo3+gZAlLY6/sHldbUpV8MQIC2HXwCjNQAldUWQkMVWSieU3eE4fEUrfRxIwKOXZ/hV5oA9PSnnVAJyRzXuzYijtKPV15D3InnAr3TsgLGw3kWjPUDgXecqxsIo8hnuYaVIcNPJT12mBlZYtBckf4DAMl76/xwy0Y5vdLZX8/MICl8MoXn4a4DXfhyD/SG0mLYUOepdxAKjZNV5EfTQgUVkiZlYRkiKEU0jRy1moRbXDwJ4r7t1sVASO14D8r8JfkPUhqFovijVmk5+dLbLEQlr6mbEe6221riOD2a/Eq8CTukkYzzXxSDfohVniqHO3mLA="
              ],
              "n": "p2ZcAYOMRWIVqO8Ih3qiLXoL0antgVSsyJvlHmvWJN0Oyn9xkmXX3qbJRIYN13Dj2EW0A1mGZYZBHVPDCoAe7dWLFA8UyU8ofQofQ76AXn4zEhI5ETnj5ZkqSMTfZuA8sbKtLtO7alVTPok24a4sfm4ECG8k5Rx59UOX1JIVOsvQLnWhnxYmoe-fB52XqnhY6tXF3Y-v-QC2jCWo1yZpG_ZpegMu4WcmT3zqxWqT4pbamCUH49IfJbVhRISF9JQdytz_ylfzaow4-QTgpMQHx27L99AFhgL9moxglyMmI8OO8yyoabWdkE9GPtKYiaNwxlfagze6sA0XMuWAMAH3Nw",
              "e": "AQAB",
              "kid": "MjdFNjIxNjhFN0Y4N0E4RkFCODUyQzAyMUNBQzkxQjNFMDI2MkUyMA",
              "x5t": "MjdFNjIxNjhFN0Y4N0E4RkFCODUyQzAyMUNBQzkxQjNFMDI2MkUyMA"
            }
          ]
        }
        """

        access_token = {
            'access_token': 'fixture-openid-auth0-access-token',
            'id_token': fixture_id_token({
                'nickname': 'admin',
                'name': 'admin@alerta.dev',
                'picture': 'https://s.gravatar.com/avatar/306a3194fc6a72de959171d2242f31a7?s=480&r=pg&d=https%3A%2F%2Fcdn.auth0.com%2Favatars%2Fad.png',
                'email': 'admin@alerta.dev',
                'email_verified': False,
                'sub': 'auth0|5c9f106d18518c11b70cae99',
            }),
            'scope': 'openid profile email',
            'expires_in': 86400,
            'token_type': 'Bearer',
        }

        userinfo = """
        {
          "sub": "auth0|5c9f106d18518c11b70cae99",
          "nickname": "admin",
          "name": "admin@alerta.dev",
          "picture": "https://s.gravatar.com/avatar/306a3194fc6a72de959171d2242f31a7?s=480&r=pg&d=https%3A%2F%2Fcdn.auth0.com%2Favatars%2Fad.png",
          "updated_at": "2019-03-30T06:58:35.256Z",
          "email": "admin@alerta.dev",
          "email_verified": false
        }
        """

        m.get('https://dev-66191jdr.eu.auth0.com/.well-known/openid-configuration', text=discovery_doc)
        m.get('https://dev-66191jdr.eu.auth0.com/.well-known/jwks.json', text=jwks_uri)
        m.post('https://dev-66191jdr.eu.auth0.com/oauth/token', json=access_token)
        m.get('https://dev-66191jdr.eu.auth0.com/userinfo', text=userinfo)

        self.app = create_app(test_config)
        self.client = self.app.test_client()

        with self.app.test_request_context('/'):
            self.app.preprocess_request()
            self.api_key = ApiKey(
                user='admin@alerta.io',
                scopes=[Scope.admin, Scope.read, Scope.write],
                text='demo-key'
            )
            self.api_key.create()

        self.headers = {
            'Authorization': f'Key {self.api_key.key}',
            'Content-type': 'application/json'
        }

        # add customer mapping
        payload = {
            'customer': 'Foo Corp',
            'match': 'admin'
        }
        response = self.client.post('/customer', data=json.dumps(payload),
                                    content_type='application/json', headers=self.headers)
        self.assertEqual(response.status_code, 201)

        response = self.client.post('/auth/openid', data=authorization_grant, content_type='application/json')
        self.assertEqual(response.status_code, 200, response.data)
        data = json.loads(response.data.decode('utf-8'))

        with self.app.test_request_context('/'):
            claims = Jwt.parse(data['token'], verify=False)

        self.assertEqual(claims.name, 'admin@alerta.dev', claims)
        self.assertEqual(claims.preferred_username, 'admin', claims)
        self.assertEqual(claims.email, 'admin@alerta.dev', claims)
        self.assertEqual(claims.provider, 'openid', claims)
        # self.assertEqual(claims.roles, ['user'], claims)
        self.assertEqual(claims.scopes, ['read', 'write'], claims)
        self.assertEqual(claims.email_verified, False, claims)
        self.assertEqual(claims.customers, ['Foo Corp'], claims)

        token_endpoint_request = m.request_history[2]
        self.assertEqual(
            token_endpoint_request.headers.get('Authorization'),
            basic_auth_header(test_config)
        )

    @requests_mock.mock()
    def test_openid_idp(self, m):

        test_config = {
            'TESTING': True,
            'AUTH_REQUIRED': True,
            'AUTH_PROVIDER': 'openid',
            'OIDC_ISSUER_URL': 'https://dev-66191jdr.eu.auth0.com/',
            'OAUTH2_CLIENT_ID': 'fixture-openid-idp-client-id',
            'OAUTH2_CLIENT_SECRET': 'fixture-client-secret',
        }

        authorization_grant = """
        {
          "code": "fixture-openid-idp-authorization-code",
          "clientId": "fixture-openid-idp-client-id",
          "redirectUri": "http://local.alerta.io:8000",
          "state": "051pvr3x5e4y"
        }
        """

        discovery_doc = """
        {
          "issuer": "https://dev-66191jdr.eu.auth0.com/",
          "authorization_endpoint": "https://dev-66191jdr.eu.auth0.com/authorize",
          "token_endpoint": "https://dev-66191jdr.eu.auth0.com/oauth/token",
          "userinfo_endpoint": "https://dev-66191jdr.eu.auth0.com/userinfo",
          "mfa_challenge_endpoint": "https://dev-66191jdr.eu.auth0.com/mfa/challenge",
          "jwks_uri": "https://dev-66191jdr.eu.auth0.com/.well-known/jwks.json",
          "registration_endpoint": "https://dev-66191jdr.eu.auth0.com/oidc/register",
          "revocation_endpoint": "https://dev-66191jdr.eu.auth0.com/oauth/revoke",
          "scopes_supported": [
            "openid",
            "profile",
            "offline_access",
            "name",
            "given_name",
            "family_name",
            "nickname",
            "email",
            "email_verified",
            "picture",
            "created_at",
            "identities",
            "phone",
            "address"
          ],
          "response_types_supported": [
            "code",
            "token",
            "id_token",
            "code token",
            "code id_token",
            "token id_token",
            "code token id_token"
          ],
          "response_modes_supported": [
            "query",
            "fragment",
            "form_post"
          ],
          "subject_types_supported": [
            "public"
          ],
          "id_token_signing_alg_values_supported": [
            "HS256",
            "RS256"
          ],
          "token_endpoint_auth_methods_supported": [
            "client_secret_basic",
            "client_secret_post"
          ],
          "claims_supported": [
            "aud",
            "auth_time",
            "created_at",
            "email",
            "email_verified",
            "exp",
            "family_name",
            "given_name",
            "iat",
            "identities",
            "iss",
            "name",
            "nickname",
            "phone_number",
            "picture",
            "sub"
          ],
          "request_uri_parameter_supported": false
        }
        """

        jwks_uri = """
        {
          "keys": [
            {
              "alg": "RS256",
              "kty": "RSA",
              "use": "sig",
              "x5c": [
                "MIIDDTCCAfWgAwIBAgIJQGmNBJxybcLTMA0GCSqGSIb3DQEBCwUAMCQxIjAgBgNVBAMTGWRldi02NjE5MWpkci5ldS5hdXRoMC5jb20wHhcNMTkwMzMwMDYzODM1WhcNMzIxMjA2MDYzODM1WjAkMSIwIAYDVQQDExlkZXYtNjYxOTFqZHIuZXUuYXV0aDAuY29tMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAp2ZcAYOMRWIVqO8Ih3qiLXoL0antgVSsyJvlHmvWJN0Oyn9xkmXX3qbJRIYN13Dj2EW0A1mGZYZBHVPDCoAe7dWLFA8UyU8ofQofQ76AXn4zEhI5ETnj5ZkqSMTfZuA8sbKtLtO7alVTPok24a4sfm4ECG8k5Rx59UOX1JIVOsvQLnWhnxYmoe+fB52XqnhY6tXF3Y+v+QC2jCWo1yZpG/ZpegMu4WcmT3zqxWqT4pbamCUH49IfJbVhRISF9JQdytz/ylfzaow4+QTgpMQHx27L99AFhgL9moxglyMmI8OO8yyoabWdkE9GPtKYiaNwxlfagze6sA0XMuWAMAH3NwIDAQABo0IwQDAPBgNVHRMBAf8EBTADAQH/MB0GA1UdDgQWBBQ4VB9WhbNhas/0DpOGSvQqui8j6zAOBgNVHQ8BAf8EBAMCAoQwDQYJKoZIhvcNAQELBQADggEBACix5lFpyx46oTNwwsJKVo3+gZAlLY6/sHldbUpV8MQIC2HXwCjNQAldUWQkMVWSieU3eE4fEUrfRxIwKOXZ/hV5oA9PSnnVAJyRzXuzYijtKPV15D3InnAr3TsgLGw3kWjPUDgXecqxsIo8hnuYaVIcNPJT12mBlZYtBckf4DAMl76/xwy0Y5vdLZX8/MICl8MoXn4a4DXfhyD/SG0mLYUOepdxAKjZNV5EfTQgUVkiZlYRkiKEU0jRy1moRbXDwJ4r7t1sVASO14D8r8JfkPUhqFovijVmk5+dLbLEQlr6mbEe6221riOD2a/Eq8CTukkYzzXxSDfohVniqHO3mLA="
              ],
              "n": "p2ZcAYOMRWIVqO8Ih3qiLXoL0antgVSsyJvlHmvWJN0Oyn9xkmXX3qbJRIYN13Dj2EW0A1mGZYZBHVPDCoAe7dWLFA8UyU8ofQofQ76AXn4zEhI5ETnj5ZkqSMTfZuA8sbKtLtO7alVTPok24a4sfm4ECG8k5Rx59UOX1JIVOsvQLnWhnxYmoe-fB52XqnhY6tXF3Y-v-QC2jCWo1yZpG_ZpegMu4WcmT3zqxWqT4pbamCUH49IfJbVhRISF9JQdytz_ylfzaow4-QTgpMQHx27L99AFhgL9moxglyMmI8OO8yyoabWdkE9GPtKYiaNwxlfagze6sA0XMuWAMAH3Nw",
              "e": "AQAB",
              "kid": "MjdFNjIxNjhFN0Y4N0E4RkFCODUyQzAyMUNBQzkxQjNFMDI2MkUyMA",
              "x5t": "MjdFNjIxNjhFN0Y4N0E4RkFCODUyQzAyMUNBQzkxQjNFMDI2MkUyMA"
            }
          ]
        }
        """

        # using GitHub credentials
        access_token = {
            'access_token': 'fixture-openid-idp-access-token',
            'id_token': fixture_id_token({
                'nickname': 'satterly',
                'name': 'Nick Satterly',
                'picture': 'https://avatars0.githubusercontent.com/u/615057?v=4',
                'email': 'nfsatterly@gmail.com',
                'email_verified': True,
                'sub': 'github|615057',
            }),
            'scope': 'openid profile email',
            'expires_in': 86400,
            'token_type': 'Bearer',
        }

        userinfo = """
        {
          "sub": "github|615057",
          "nickname": "satterly",
          "name": "Nick Satterly",
          "picture": "https://avatars0.githubusercontent.com/u/615057?v=4",
          "updated_at": "2020-11-09T00:06:20.081Z",
          "email": "nfsatterly@gmail.com",
          "email_verified": true
        }
        """

        m.get('https://dev-66191jdr.eu.auth0.com/.well-known/openid-configuration', text=discovery_doc)
        m.get('https://dev-66191jdr.eu.auth0.com/.well-known/jwks.json', text=jwks_uri)

        m.post('https://dev-66191jdr.eu.auth0.com/oauth/token', json=access_token)
        m.get('https://dev-66191jdr.eu.auth0.com/userinfo', text=userinfo)

        self.app = create_app(test_config)
        self.client = self.app.test_client()

        with self.app.test_request_context('/'):
            self.app.preprocess_request()
            self.api_key = ApiKey(
                user='admin@alerta.io',
                scopes=[Scope.admin, Scope.read, Scope.write],
                text='demo-key'
            )
            self.api_key.create()

        self.headers = {
            'Authorization': f'Key {self.api_key.key}',
            'Content-type': 'application/json'
        }

        response = self.client.post('/auth/openid', data=authorization_grant, content_type='application/json')
        self.assertEqual(response.status_code, 200, response.data)
        data = json.loads(response.data.decode('utf-8'))

        with self.app.test_request_context('/'):
            claims = Jwt.parse(data['token'], verify=False)

        self.assertEqual(claims.subject, 'github|615057', claims)
        self.assertEqual(claims.oid, None, claims)
        self.assertEqual(claims.preferred_username, 'satterly', claims)
        self.assertEqual(claims.email, 'nfsatterly@gmail.com', claims)
        self.assertEqual(claims.email_verified, True, claims)

        # using Google credentials
        access_token = {
            'access_token': 'fixture-openid-idp-2-access-token',
            'id_token': fixture_id_token({
                'nickname': 'nfsatterly',
                'name': 'Nick Satterly',
                'picture': 'https://lh3.googleusercontent.com/a-/AOh14GhVkKzPmr4Fq8r4H7tty7Bsh9Uf6ZQWfqUxRS9YnQ=s96-c',
                'email': 'nfsatterly@gmail.com',
                'email_verified': True,
                'sub': 'google-oauth2|104004764824066359390',
            }),
            'scope': 'openid profile email',
            'expires_in': 86400,
            'token_type': 'Bearer',
        }

        userinfo = """
        {
          "sub": "google-oauth2|104004764824066359390",
          "given_name": "Nick",
          "family_name": "Satterly",
          "nickname": "nfsatterly",
          "name": "Nick Satterly",
          "picture": "https://lh3.googleusercontent.com/a-/AOh14GhVkKzPmr4Fq8r4H7tty7Bsh9Uf6ZQWfqUxRS9YnQ=s96-c",
          "locale": "en-GB",
          "updated_at": "2020-11-09T00:12:26.848Z",
          "email": "nfsatterly@gmail.com",
          "email_verified": true
        }
        """

        m.post('https://dev-66191jdr.eu.auth0.com/oauth/token', json=access_token)
        m.get('https://dev-66191jdr.eu.auth0.com/userinfo', text=userinfo)

        response = self.client.post('/auth/openid', data=authorization_grant, content_type='application/json')
        self.assertEqual(response.status_code, 200, response.data)
        data = json.loads(response.data.decode('utf-8'))

        with self.app.test_request_context('/'):
            claims = Jwt.parse(data['token'], verify=False)

        self.assertEqual(claims.subject, 'google-oauth2|104004764824066359390', claims)
        self.assertEqual(claims.oid, 'github|615057', claims)
        self.assertEqual(claims.preferred_username, 'nfsatterly', claims)
        self.assertEqual(claims.email, 'nfsatterly@gmail.com', claims)
        self.assertEqual(claims.email_verified, True, claims)

        token_endpoint_request = m.request_history[2]
        self.assertEqual(
            token_endpoint_request.headers.get('Authorization'),
            basic_auth_header(test_config)
        )

    @requests_mock.mock()
    def test_openid_okta(self, m):

        test_config = {
            'TESTING': True,
            'AUTH_REQUIRED': True,
            'AUTH_PROVIDER': 'openid',
            'OIDC_ISSUER_URL': 'https://dev-490527.okta.com/oauth2/default',
            'OAUTH2_CLIENT_ID': 'fixture-openid-okta-client-id',
            'OAUTH2_CLIENT_SECRET': 'fixture-client-secret',
            'OIDC_ROLE_CLAIM': 'groups',
            # 'OIDC_CUSTOM_CLAIM': 'groups',
            'CUSTOMER_VIEWS': True,
        }

        authorization_grant = """
        {
          "code": "fixture-openid-okta-authorization-code",
          "clientId": "fixture-openid-okta-client-id",
          "redirectUri": "http://local.alerta.io:8000",
          "state": "p3hmwtujboq"
        }
        """

        discovery_doc = """
        {
          "issuer": "https://dev-490527.okta.com/oauth2/default",
          "authorization_endpoint": "https://dev-490527.okta.com/oauth2/default/v1/authorize",
          "token_endpoint": "https://dev-490527.okta.com/oauth2/default/v1/token",
          "userinfo_endpoint": "https://dev-490527.okta.com/oauth2/default/v1/userinfo",
          "registration_endpoint": "https://dev-490527.okta.com/oauth2/v1/clients",
          "jwks_uri": "https://dev-490527.okta.com/oauth2/default/v1/keys",
          "response_types_supported": [
            "code",
            "id_token",
            "code id_token",
            "code token",
            "id_token token",
            "code id_token token"
          ],
          "response_modes_supported": [
            "query",
            "fragment",
            "form_post",
            "okta_post_message"
          ],
          "grant_types_supported": [
            "authorization_code",
            "implicit",
            "refresh_token",
            "password"
          ],
          "subject_types_supported": [
            "public"
          ],
          "id_token_signing_alg_values_supported": [
            "RS256"
          ],
          "scopes_supported": [
            "openid",
            "profile",
            "email",
            "address",
            "phone",
            "offline_access"
          ],
          "token_endpoint_auth_methods_supported": [
            "client_secret_basic",
            "client_secret_post",
            "client_secret_jwt",
            "private_key_jwt",
            "none"
          ],
          "claims_supported": [
            "iss",
            "ver",
            "sub",
            "aud",
            "iat",
            "exp",
            "jti",
            "auth_time",
            "amr",
            "idp",
            "nonce",
            "name",
            "nickname",
            "preferred_username",
            "given_name",
            "middle_name",
            "family_name",
            "email",
            "email_verified",
            "profile",
            "zoneinfo",
            "locale",
            "address",
            "phone_number",
            "picture",
            "website",
            "gender",
            "birthdate",
            "updated_at",
            "at_hash",
            "c_hash"
          ],
          "code_challenge_methods_supported": [
            "S256"
          ],
          "introspection_endpoint": "https://dev-490527.okta.com/oauth2/default/v1/introspect",
          "introspection_endpoint_auth_methods_supported": [
            "client_secret_basic",
            "client_secret_post",
            "client_secret_jwt",
            "private_key_jwt",
            "none"
          ],
          "revocation_endpoint": "https://dev-490527.okta.com/oauth2/default/v1/revoke",
          "revocation_endpoint_auth_methods_supported": [
            "client_secret_basic",
            "client_secret_post",
            "client_secret_jwt",
            "private_key_jwt",
            "none"
          ],
          "end_session_endpoint": "https://dev-490527.okta.com/oauth2/default/v1/logout",
          "request_parameter_supported": true,
          "request_object_signing_alg_values_supported": [
            "HS256",
            "HS384",
            "HS512",
            "RS256",
            "RS384",
            "RS512",
            "ES256",
            "ES384",
            "ES512"
          ]
        }
        """

        jwks_uri = """
        {
          "keys": [
            {
              "kty": "RSA",
              "alg": "RS256",
              "kid": "KFvbIZMjjk6Gr47SrEKO8TgeeSswjlQ33X7JCgcnePk",
              "use": "sig",
              "e": "AQAB",
              "n": "meBXoV6oDzN2Rt0Ew7LxlRwmJHatDQ7LOeeW-TABViwTZK_MouvI9JCLuitMjNy-8ex9fl_JXuGsSej7oLgdlkPeinSzmsiMCxpiG2-v4JCdj5gYsKzAkP6j9QV4YHtBT-dds076aMlS1rVDUPiaIXP-PBAvdm4csUNO3aqNmCv1W-xyMTQ7GM_m3Ur-6QLT5gs78-Zhc_dnEljuqrG2zqVPfN7p03l8Ycic_mpE9oT2fevaOQY34ubSjbapYp-8Wz6yEVqAhCWC9LNRtkymGAObBLfaPvr3HKUmtXRYVIahodyDioKLqLAFWklqlqsVm1C-ID8dkdhz3k0Sc_UAsw"
            }
          ]
        }
        """

        access_token = {
            'access_token': 'fixture-openid-okta-access-token',
            'token_type': 'Bearer',
            'expires_in': 3600,
            'scope': 'openid profile email',
            'id_token': fixture_id_token({
                'sub': '00uc5sopceb89h5Sk356',
                'name': 'Nick Satterly',
                'email': 'nfs@alerta.dev',
                'preferred_username': 'nfs@alerta.dev',
            }),
        }

        userinfo = """
        {
          "sub": "00uc5sopceb89h5Sk356",
          "name": "Nick Satterly",
          "locale": "en-US",
          "email": "nfs@alerta.dev",
          "preferred_username": "nfs@alerta.dev",
          "given_name": "Nick",
          "family_name": "Satterly",
          "zoneinfo": "America/Los_Angeles",
          "updated_at": 1551995091,
          "email_verified": true,
          "groups": [
            "Everyone"
          ]
        }
        """

        m.get('https://dev-490527.okta.com/oauth2/default/.well-known/openid-configuration', text=discovery_doc)
        m.get('https://dev-490527.okta.com/oauth2/default/v1/keys', text=jwks_uri)
        m.post('https://dev-490527.okta.com/oauth2/default/v1/token', json=access_token)
        m.get('https://dev-490527.okta.com/oauth2/default/v1/userinfo', text=userinfo)

        self.app = create_app(test_config)
        self.client = self.app.test_client()

        with self.app.test_request_context('/'):
            self.app.preprocess_request()
            self.api_key = ApiKey(
                user='admin@alerta.io',
                scopes=[Scope.admin, Scope.read, Scope.write],
                text='demo-key'
            )
            self.api_key.create()

        self.headers = {
            'Authorization': f'Key {self.api_key.key}',
            'Content-type': 'application/json'
        }

        # add customer mapping
        payload = {
            'customer': 'Alerta Dev',
            'match': 'nfs@alerta.dev'
        }
        response = self.client.post('/customer', data=json.dumps(payload),
                                    content_type='application/json', headers=self.headers)
        self.assertEqual(response.status_code, 201)

        response = self.client.post('/auth/openid', data=authorization_grant, content_type='application/json')
        self.assertEqual(response.status_code, 200, response.data)
        data = json.loads(response.data.decode('utf-8'))

        from alerta.models.token import Jwt
        with self.app.test_request_context('/'):
            claims = Jwt.parse(data['token'], verify=False)

        self.assertEqual(claims.name, 'Nick Satterly', claims)
        self.assertEqual(claims.preferred_username, 'nfs@alerta.dev', claims)
        self.assertEqual(claims.email, 'nfs@alerta.dev', claims)
        self.assertEqual(claims.provider, 'openid', claims)
        self.assertEqual(claims.groups, ['Everyone'], claims)
        self.assertEqual(claims.scopes, ['read', 'write'], claims)
        self.assertEqual(claims.email_verified, True, claims)
        self.assertEqual(claims.customers, ['Alerta Dev'], claims)

        token_endpoint_request = m.request_history[2]
        self.assertEqual(
            token_endpoint_request.headers.get('Authorization'),
            basic_auth_header(test_config)
        )
