# Time-addressable Media Store implementation

This solution deploys the AWS Infrastructure required to create sample implementation of the [BBC TAMS API](https://github.com/bbc/tams).

**NOTE: This solution is supplied as a reference TAMS API implementation. It is expected to be used in a development environment only to get familiar with the TAMS API. It is not supplied as a production-ready solution.**

## Pre-requisites

Before deploying this solution a CloudWatch log role ARN needs to be created and API Gateway configured to make use of it in your chosen region.

- [Create the required IAM role](https://docs.aws.amazon.com/apigateway/latest/developerguide/set-up-logging.html?icmpid=apigateway_console_help#set-up-access-logging-permissions)
- [Set up API Gateway to use this role](https://docs.aws.amazon.com/apigateway/latest/developerguide/set-up-logging.html?icmpid=apigateway_console_help#set-up-access-logging-using-console)

### Verify your VPC configuration

If you choose the option to deploy the solution in an existing VPC, you must ensure that the TAMS API Lambda functions running in the private subnets of your VPC can connect to other AWS services. This can be achieved with [NAT gateways](https://docs.aws.amazon.com/vpc/latest/userguide/vpc-nat-gateway.html). However, this solution does not require internet access as long the required [VPC Endpoints](https://docs.aws.amazon.com/whitepapers/latest/aws-privatelink/what-are-vpc-endpoints.html) are available.

#### VPC Endpoints

If you choose to let this solution deploy a new VPC all the required VPC Endpoints will be created automatically.

If you are choosing to use an existing VPC then you should ensure that the subnets being supplied are able to access the internet or ensure you have the following VPC Endpoints in place:

| Service  | Endpoint Type |
| -------- | ------------- |
| s3       | Gateway       |
| dynamodb | Gateway       |
| sqs      | Interface     |
| events   | Interface     |
| ssm      | Interface     |

## Deploy the sample application

**NOTE: When deploying this solution please be sure to get the latest version from the [Releases](https://github.com/awslabs/time-addressable-media-store/releases) page in GitHub. The `main` branch often contains pre-release code that may not be fully stable. It also follows the TAMS spec's own `main` branch, so it can implement spec changes that are not yet in a published TAMS spec version. Each release implements a published TAMS spec version, stated in its release notes. See [Branching and releases](docs/BRANCHING_AND_RELEASES.md).**

The Serverless Application Model Command Line Interface (SAM CLI) is an extension of the AWS CLI that adds functionality for building and testing Lambda applications. It uses Docker to run your functions in an Amazon Linux environment that matches Lambda. It can also emulate your application's build environment and API.

To use the SAM CLI, you need the following tools.

- SAM CLI - [Install the SAM CLI](https://docs.aws.amazon.com/serverless-application-model/latest/developerguide/serverless-sam-cli-install.html)
- Docker - [Install Docker community edition](https://hub.docker.com/search/?type=edition&offering=community)

To build and deploy your application for the first time, run the following in your shell:

```bash
sam build --use-container
sam deploy --guided
```

**NOTE: The Neptune database takes approximately 20mins to create. Neptune also requires a VPC which is why there are VPC parameters mentioned below.**

The first command will build the source of your application. The second command will package and deploy your application to AWS, with a series of prompts:

- **Stack Name**: The name of the stack to deploy to CloudFormation. This should be unique to your account and region, and a good starting point would be something matching your project name.
- **AWS Region**: The AWS region you want to deploy your app to.
- **VpcId**: Specify an existing VPC Id, leave blank to have one created.
- **VpcAZs**: Specify a comma-separated list of availability zones (for example `us-east-1a,us-east-1b`) to use when a VPC is specified. The number of AZs must match the number of private subnets specified in PrivateSubnetIds. Leave blank if VPC being created.
- **PrivateSubnetIds**: Specify a comma-delimited list of the Private Subnet Ids to be used in the existing VPC. **NOTE: These MUST be *PRIVATE* Subnets. When placed in a Public subnet Lambdas do not receive Public IPs and all network routing will fail. A Public subnet is determined by the default route being to an Internet Gateway.**
- **DnsServerCidr1** to **DnsServerCidr4**: Only for an existing VPC (`VpcId` set) whose DHCP options set custom DNS servers rather than the Amazon provided DNS. Specify the CIDR of each DNS server, for example `10.0.0.2/32`, so that the VPC Lambdas can query them on port 53 over UDP and TCP. The Lambda security group otherwise allows only HTTPS and Neptune egress, and name resolution times out. Each value must be an IPv4 CIDR with a prefix length between /16 and /32. Leave the others blank. Ignored when the stack creates the VPC, which uses the Amazon provided DNS. **NOTE: These parameters only cover IPv4 DNS servers. A VPC whose DHCP options list IPv6 DNS servers is not supported.**
- **NeptuneDBInstanceClass**: Neptune Cluster Instance class, for example `db.serverless` or `db.r7g.large`
- **NeptuneServerlessConfiguration**: Neptune Serverless Scaling Configuration. Must be a list of two values, MinCapacity and MaxCapacity, separated by commas. Valid values between 1–128.
- **DeployWaf**: Specify whether you want the solution behind a WAF.
- **EnableWebhooks**: Specify whether the API offers webhooks (default `Yes`). With `No`, the `/service` endpoint does not list `webhooks` in `event_stream_mechanisms`, every `/service/webhooks` endpoint returns 404, and the webhook functions, queues and alarm are not deployed, so webhooks add no Lambda or Neptune load. One unused IAM role, `WebhooksFunctionRole`, is still created because additional storage backend stacks import its name. API events are still published to the stack's EventBus, so you can attach your own EventBridge rules to it. Webhooks already registered stay stored, and receive events again if you switch back to `Yes`. Events published while set to `No` are not delivered to them, and switching to `No` discards any deliveries still queued.
- **JwtIssuerUrl**: [Optional] The URL for the issuer of the JWT tokens you wish to authenticate with (for example, your own identity provider). Leave this blank if you wish to deploy Cognito for auth or if providing your own Lambda Authorizer. **Note: Only one of JwtIssuerUrl or LambdaAuthorizerArn can be provided.**
- **LambdaAuthorizerArn**: [Optional] The ARN of an existing Lambda Authorizer to use for custom authentication logic. Leave blank to use the default Lambda Authorizer (which validates JWT tokens from either Cognito or your specified issuer). **Note: Only one of JwtIssuerUrl or LambdaAuthorizerArn can be provided.**
- **AuthorizerCacheTtl**: The number of seconds API Gateway caches each authorization decision, from 0 to 3600 (default 300). Caching reduces authorizer latency and cost, but a token can keep working for up to this many seconds after it expires. Set to 0 to disable caching, which runs the authorizer on every request. Applies to all authentication options.
- **Confirm changes before deploy**: If set to yes, any change sets will be shown to you before execution for manual review. If set to no, the AWS SAM CLI will automatically deploy application changes.
- **Allow SAM CLI IAM role creation**: Many AWS SAM templates, including this example, create AWS IAM roles required for the AWS Lambda function(s) included to access AWS services. By default, these are scoped down to minimum required permissions. To deploy an AWS CloudFormation stack which creates or modifies IAM roles, the `CAPABILITY_IAM` value for `capabilities` must be provided. If permission isn't provided through this prompt, to deploy this example you must explicitly pass `--capabilities CAPABILITY_IAM` to the `sam deploy` command.
- **Save arguments to samconfig.toml**: If set to yes, your choices will be saved to a configuration file inside the project, so that in the future you can just re-run `sam deploy` without parameters to deploy changes to your application.

You can find your API Gateway Endpoint URL in the output values displayed after deployment.

## Usage

**Note:** An associated repository [time-addressable-media-store-tools](https://github.com/aws-samples/time-addressable-media-store-tools) is available to be used as a sample to give you a basic Web UI to help visualize your TAMS Store.

### Authorization

The API uses a Lambda Authorizer to validate JWT tokens and enforce scope-based authorization. You have three authentication options:

1. **Use the deployed Cognito User Pool** (default when both `JwtIssuerUrl` and `LambdaAuthorizerArn` are left blank)
   - Cognito User Pool is deployed
   - A Lambda Authorizer is deployed to validate Cognito-issued JWT tokens

2. **Use your own JWT issuer** (by providing `JwtIssuerUrl` during deployment)
   - Cognito is NOT deployed
   - A Lambda Authorizer is deployed to validate JWT tokens from your specified issuer
   - Useful when you have an existing identity provider that issues JWT tokens

3. **Use your own Lambda Authorizer** (by providing `LambdaAuthorizerArn` during deployment)
   - Cognito is NOT deployed
   - No Lambda Authorizer is deployed
   - You provide your own custom authorization logic

**Note:** Only one of `JwtIssuerUrl` or `LambdaAuthorizerArn` can be provided. If you provide either parameter, Cognito will not be created and Cognito-related outputs will be empty.

#### JWT Token Requirements (When Using Your Own JWT Issuer)

If you provide your own JWT issuer via the `JwtIssuerUrl` parameter, your JWT tokens must include the following claims:

- **iss** (required): The issuer URL, must match the `JwtIssuerUrl` you provided during deployment
- **scope** (required): Space-separated string of OAuth scopes (for example, "tams-api/read tams-api/write")
- **sub** (required): Subject identifier, used as a fallback for the username when `username` is not provided
- **username** (optional): Username of the authenticated user. If not provided, the `sub` claim will be used. This value is recorded in the `created_by` and `updated_by` fields when resources are created or modified

Example JWT payload:

```json
{
  "iss": "https://your-identity-provider.com",
  "sub": "user-12345",
  "username": "john.doe@example.com",
  "scope": "tams-api/read tams-api/write",
  "exp": 1234567890
}
```

#### Custom Lambda Authorizer Requirements

If you provide your own Lambda Authorizer via the `LambdaAuthorizerArn` parameter, your authorizer must return a context object with the following structure:

```json
{
  "context": {
    "scopes": "[\"tams-api/read\", \"tams-api/write\"]",
    "username": "john.doe@example.com"
  }
}
```

- **scopes** (required): JSON-encoded string containing an array of OAuth scope strings
- **username** (required): String identifying the user making the request. This value is recorded in the `created_by` and `updated_by` fields when resources are created or modified

#### Using Cognito (Default)

The solution comes with an App Client already created for you. If required, you can create others for differing access patterns as required.

You will need to authenticate with the API using an `Authorization` header. The header follows the traditional `Bearer {token}` syntax.

The guide below assumes you are using **Client credentials** [OAuth 2.0 grant](https://docs.aws.amazon.com/cognito/latest/developerguide/federation-endpoints-oauth-grants.html) for "machine-to-machine" access using the pre-configured App Client.

To request an access token, you will require 4 pieces of information:

- **Client Id**: This can be retrieved from the Outputs of the Cloudformation Stack created during deployment or by browsing to the Cognito User Pool console and locating the App Client named `{STACK_NAME}-CognitoStack-{XXX}-all-scopes`.

- **Client Secret**: This can be retrieved from the Cognito User Pool console and locating the App Client named `{STACK_NAME}-CognitoStack-{XXX}-all-scopes`. Click on this App Client to view its details and you will see an option to copy the Client secret.
**NOTE: This Client secret is confidential, and care should be taken to store this value securely so that 3rd parties are not able to access it.**

- **Token URL**: This can be retrieved from the Outputs of the Cloudformation Stack created during deployment.

- **OAuth scope(s)**: Access to API methods is controlled by specific scopes. The options available are:
  - tams-api/admin - full administrative access to all methods
  - tams-api/read - required for GET and HEAD methods
  - tams-api/write - required for PUT and POST methods
  - tams-api/delete - required for DELETE methods

    **NOTE: Supplying more than one scope is allowed, it just means the resulting token will be able to call a combination of allowed methods.**

To request a token, you need to `POST` to the `TOKEN Url`:

```bash
curl -X POST -d 'client_id=XXX&client_secret=XXX&grant_type=client_credentials&scope=tams-api/read' https://XXXXX
```

This request will return JSON that will contain the `access_token`. Take the value of this token and create the `Authorization` header. Pass this header on all requests to the API to be authenticated.

Authorization is handled by the Lambda Authorizer which validates the JWT token and checks that the supplied OAuth scopes match the required scopes for the requested API method.

### Additional Storage

[Version 7](https://github.com/bbc/tams/releases/tag/7.0) of the TAMS API specification introduced new functionality that allows the client to choose between different "storage backends" where available.

This solution deploys with a default storage backend using a dedicated S3 bucket.

If desired, addtional S3 buckets can be deployed as separate TAMS storage backends. This is done by deploying separate Cloudformation Stacks with [this](storage_backend.yaml) template. It only takes a single parameter and that is the name of the main TAMS API stack.

> **Note:** This template does NOT require the SAM cli to deploy it. It can be done directly in the Cloudformation Console or via any other Cloudformation create stack option.

## Architecture Diagram

![Architecture Diagram](docs/images/architecture.png)

## Cleanup

To delete the solution, use the SAM CLI, you can run the following:

```bash
sam delete
```

> **After using `sam delete` the S3 Bucket and DynamoDB table(s) will still need to be deleted manually via the AWS Console if you do not want to retain the data.**

## Security

See [CONTRIBUTING](CONTRIBUTING.md#security-issue-notifications) for more information.

## License

This library is licensed under the MIT-0 License. See the LICENSE file.
